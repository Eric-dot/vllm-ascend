"""Bounded read-through DRAM copies for the single-prefix Prefill experiment."""
import atexit
import hashlib
import json
import logging
import os
import re
import subprocess
import sys
import time
import threading
from collections import Counter, OrderedDict
from pathlib import Path
from uuid import UUID

LOG = logging.getLogger(__name__)
GIB = 1 << 30


def aligned(result, count):
    try:
        return result is not None and len(result) == count and all(isinstance(v, int) for v in result)
    except TypeError:
        return False


def native_headroom(service):
    """Keep segment and global DRAM below 60%, below the controller high-water mark of 70%."""
    raw = subprocess.check_output(['curl', '-fsS', '--max-time', '1', 'http://127.0.0.1:29613/metrics'],
                                  text=True, timeout=2)
    def value(metric, labels):
        match = re.search('^' + re.escape(metric + '{' + labels + '} ') + r'(\S+)$', raw, re.M)
        if not match:
            raise ValueError(metric)
        return int(float(match.group(1)))
    local = f'segment="rank-{service}-dram"'
    medium = 'medium="dram"'
    cap = value('memcache_segment_capacity_bytes', local)
    total = value('memcache_total_capacity_bytes', medium)
    if cap != 80 * GIB or total != 8 * cap:
        return 0
    local_free = cap * 6 // 10 - value('memcache_segment_allocated_bytes', local)
    global_free = total * 6 // 10 - value('memcache_allocated_bytes', medium)
    return max(0, min(local_free, global_free // 8))


class LocalReader:
    def __init__(self, backend, original, groups, identity, scope, budget, report_dir, replica, to_global, headroom=native_headroom):
        self.backend = backend
        self.original = original
        self.groups = frozenset(groups)
        self.identity = identity
        self.scope = UUID(scope).hex
        self.budget = budget
        self.replica = replica
        self.to_global = to_global
        self.headroom = headroom
        self.sample_lock = threading.Lock()
        self.remembered = (0.0, 0)
        self.service = None
        self.placements = {}
        self.max_seen = 4096
        self.max_entries = 512
        self.ready = {}
        self.seen = OrderedDict()
        self.pending = set()
        self.attempted = set()
        self.already_local = set()
        self.charged = 0
        self.lock = threading.Lock()
        self.metrics = Counter()
        self.output = Path(report_dir) / f'{self.scope}-{identity}.json'
        self.observe = self.output.parent / "observe-requests"
        self.timeline = self.output.with_suffix(".jsonl")
        self.output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        marker = self.output.with_suffix('.owner')
        # A restarted worker must not charge a fresh budget against aliases left by its predecessor.
        try:
            with marker.open('x') as fp:
                fp.write(str(os.getpid()))
        except FileExistsError:
            self.budget = 0
            self.metrics['restarted_budget_disabled'] = 1
            self.output = self.output.with_name(f'{self.output.stem}-restart-{os.getpid()}.json')
        self.flush_lock = threading.Lock()
        self.finished = threading.Event()
        self.reporter = threading.Thread(target=self._report_loop, name='ReaderLocalStats', daemon=True)
        self.reporter.start()
        atexit.register(self.close)

    def alias(self, key):
        digest = hashlib.sha256(key.encode('utf-8')).hexdigest()
        return f'frc-reader-v1/{self.scope}/{self.identity}/{digest}'

    def eligible(self, key):
        try:
            group, role = key.rsplit('@group:', 1)[1].split('@cache_role:', 1)
            return int(group) in self.groups and role.split('@', 1)[0] == 'kv'
        except (IndexError, ValueError):
            return False

    def _report_loop(self):
        while not self.finished.wait(2):
            self.flush()

    def flush(self):
        try:
            with self.flush_lock:
                with self.lock:
                    stats = dict(self.metrics, budget_bytes=self.budget, charged_bytes=self.charged,
                                 ready_keys=len(self.ready), pending_keys=len(self.pending), pid=os.getpid(),
                                 snapshot_time_unix_ns=time.time_ns(), last_safe_headroom_bytes=self.remembered[1],
                                 group_ids=sorted(self.groups), rank=self.identity, namespace=self.scope,
                                 local_service_id=self.service, placements=dict(self.placements))
                temp = self.output.with_suffix('.tmp')
                temp.write_text(json.dumps(stats, sort_keys=True))
                temp.replace(self.output)
        except OSError:
            LOG.exception('Could not write reader-local counters')

    def close(self):
        if self.finished.is_set():
            return
        self.finished.set()
        self.flush()

    def _inc(self, **counts):
        with self.lock:
            self.metrics.update(counts)

    def _available(self, local):
        with self.sample_lock:
            last, headroom = self.remembered
            now = time.monotonic()
            if now - last > 4:
                try:
                    headroom = self.headroom(local)
                except (OSError, subprocess.SubprocessError, ValueError):
                    headroom = 0
                    self._inc(capacity_probe_errors=1)
                self.remembered = (now, headroom)
            return max(0, headroom)

    def _candidates(self, keys, rows, indexes, codes):
        candidates = {}
        with self.lock:
            for idx in indexes:
                key = keys[idx]
                if codes[idx] != 0 or key in candidates or not self.eligible(key):
                    continue
                if key in self.ready or key in self.attempted or key in self.pending or key in self.already_local:
                    continue
                if key not in self.seen:
                    self.seen[key] = None
                    if len(self.seen) > self.max_seen:
                        self.seen.popitem(last=False)
                    continue
                nbytes = sum(rows[idx])
                if nbytes <= 0 or nbytes > self.budget - self.charged or len(self.attempted) >= self.max_entries:
                    self.metrics['budget_skips'] += 1
                    continue
                self.pending.add(key)
                candidates[key] = (idx, nbytes)
        return candidates

    def _promote(self, keys, ptrs, rows, canonical, results):
        # Each key gets at most one sighting per completed GET invocation.
        unique = list(dict.fromkeys(keys[i] for i in canonical))
        first = {}
        for idx in canonical:
            if results[idx] == 0:
                first.setdefault(keys[idx], idx)
        candidates = self._candidates(keys, rows, [first[k] for k in unique if k in first], results)
        if not candidates:
            return
        store = self.backend.store
        items = []
        try:
            local = int(store.get_local_service_id())
            self.service = local
            free = self._available(local)
            if not free:
                self._inc(capacity_skips=len(candidates))
                return
            info = store.batch_get_key_info(list(candidates))
            if info is None or len(info) != len(candidates):
                self._inc(probe_errors=1)
                return
            source_locations = {}
            with self.lock:
                for (key, (idx, nbytes)), desc in zip(candidates.items(), info):
                    if desc is None or desc.size() != nbytes:
                        continue
                    locations = tuple(map(int, desc.loc_list()))
                    if locations == (local,):
                        if len(self.already_local) < self.max_entries:
                            self.already_local.add(key)
                        continue
                    # This run uses one canonical DRAM copy. Leave multi-replica or SSD cases alone.
                    if len(locations) != 1 or not desc.gva_list() or int(desc.gva_list()[0]) <= 0:
                        continue
                    if self.charged + nbytes > free:
                        self.metrics['capacity_skips'] += 1
                        continue
                    if self.charged + nbytes > self.budget or len(self.attempted) >= self.max_entries:
                        self.metrics['budget_skips'] += 1
                        continue
                    self.charged += nbytes
                    self.attempted.add(key)
                    self.metrics['promotion_attempt_keys'] += 1
                    self.metrics['promotion_attempt_bytes'] += nbytes
                    source_locations[key] = list(locations)
                    items.append((key, idx, nbytes, self.alias(key)))
            if not items:
                return
            aliases = [x[3] for x in items]
            cfg = self.replica()
            cfg.replicaNum = 1
            cfg.preferredLocalServiceIDs = [local]
            put_start = time.perf_counter_ns()
            try:
                rc = store.batch_put_from_layers(aliases, [ptrs[i] for _, i, _, _ in items],
                                                 [rows[i] for _, i, _, _ in items], self.to_global, cfg)
            finally:
                self._inc(promotion_native_put_ns=time.perf_counter_ns() - put_start, promotion_native_put_calls=1)
            if not aligned(rc, len(items)):
                self._inc(promotion_errors=len(items))
                return
            ok = [(item, alias) for item, alias, ret in zip(items, aliases, rc) if ret == 0]
            self._inc(promotion_errors=len(items)-len(ok))
            if not ok:
                return
            verified = store.batch_get_key_info([alias for _, alias in ok])
            if verified is None or len(verified) != len(ok):
                self._inc(verification_errors=len(ok))
                return
            with self.lock:
                for ((key, _, nbytes, alias), _), desc in zip(ok, verified):
                    if desc is None or desc.size() != nbytes or list(desc.loc_list()) != [local]:
                        self.metrics['verification_errors'] += 1
                        continue
                    self.ready[key] = alias
                    self.placements[alias.split('/')[-1]] = {'source': source_locations[key],
                                                            'alias': [local], 'size_bytes': nbytes}
                    self.metrics['promoted_keys'] += 1
                    self.metrics['promoted_bytes'] += nbytes
        except Exception:
            self._inc(promotion_exceptions=1)
            LOG.exception('Reader-local promotion failed; canonical GET already completed')
        finally:
            with self.lock:
                self.pending.difference_update(candidates)

    def get(self, key, addr, size, *, memory_location=None):
        keys, ptrs, rows = key, addr, size
        if memory_location is not None or not self.budget or not keys or len(keys) != len(ptrs) or len(keys) != len(rows):
            return self.original(keys, ptrs, rows, memory_location=memory_location)
        observed = self.observe.is_file()
        if observed:
            began = time.time_ns()
        with self.lock:
            aliases = {i: self.ready[k] for i, k in enumerate(keys) if k in self.ready}
            self.metrics['get_calls'] += 1
        requested = [aliases.get(i, k) for i, k in enumerate(keys)] if aliases else keys
        try:
            result = self.original(requested, ptrs, rows)
        except Exception:
            if not aliases:
                raise
            result = None
        canonical = [i for i in range(len(keys)) if i not in aliases]
        if not aligned(result, len(keys)):
            if not aliases:
                return result
            # Partial effects of a failed mixed call are unknown. Refill the entire batch from canonical.
            retry = list(range(len(keys)))
            final = [0] * len(keys)
        else:
            final = list(result)
            retry = [i for i in aliases if final[i] != 0]
        if retry:
            failed_alias = [i for i in retry if i in aliases]
            with self.lock:
                for i in failed_alias:
                    self.ready.pop(keys[i], None)
                self.metrics['alias_fallback_keys'] += len(failed_alias)
                self.metrics['alias_fallback_bytes'] += sum(sum(rows[i]) for i in failed_alias)
            recovered = self.original([keys[i] for i in retry], [ptrs[i] for i in retry], [rows[i] for i in retry])
            if not aligned(recovered, len(retry)):
                return None
            for i, code in zip(retry, recovered):
                final[i] = int(code)
            canonical = list(dict.fromkeys(canonical + retry))
        hits = [i for i in aliases if i not in retry]
        with self.lock:
            own = [i for i in canonical if final[i] == 0 and keys[i] in self.already_local]
            self.metrics['canonical_known_same_reader_keys'] += len(own)
            self.metrics['canonical_known_same_reader_bytes'] += sum(sum(rows[i]) for i in own)
        self._inc(alias_hit_keys=len(hits), alias_hit_bytes=sum(sum(rows[i]) for i in hits),
                  canonical_ok_keys=sum(final[i] == 0 for i in canonical),
                  canonical_ok_bytes=sum(sum(rows[i]) for i in canonical if final[i] == 0))
        self._promote(keys, ptrs, rows, canonical, final)
        if observed:
            sc = sys.modules.get('sitecustomize')
            context = getattr(getattr(sc, 'state', None), 'recv', {}) or {}
            record = dict(start_wall_ns=began, end_wall_ns=time.time_ns(), request_id=context.get('request_id'),
                          alias_keys=len(hits), alias_bytes=sum(sum(rows[i]) for i in hits),
                          canonical_keys=len(canonical), canonical_bytes=sum(sum(rows[i]) for i in canonical),
                          fallback_keys=sum(i in aliases for i in retry), local_service_id=self.service,
                          status=sum(code != 0 for code in final))
            try:
                with self.timeline.open('a') as out:
                    out.write(json.dumps(record) + '\n')
            except OSError:
                LOG.exception('Could not write reader-local verification event')
        return final


def configure_reader_local(worker):
    if os.environ.get('FRC_READER_LOCAL_ENABLE') != '1' or worker.kv_role != 'kv_producer' or worker.use_layerwise:
        return
    backend = worker.m_store
    if type(backend).__name__ != 'MemcacheBackend' or int(worker.pcp_size) != 8:
        return
    from memcache_hybrid import ReplicateConfig, L2G
    from vllm.v1.kv_cache_interface import AttentionSpec
    from vllm_ascend.core.kv_cache_compat import UniformTypeKVCacheSpecs, get_group_layout
    groups = set()
    for group_id, group in enumerate(worker.kv_cache_config.kv_cache_groups):
        layout = get_group_layout(group)
        specs = list(layout.kv_cache_specs.values()) if isinstance(layout, UniformTypeKVCacheSpecs) else [layout]
        if specs and group_id not in worker.sharded_mamba_group_ids and all(isinstance(s, AttentionSpec) for s in specs):
            groups.add(group_id)
    if not groups:
        LOG.warning('No shared attention groups detected; reader-local copies disabled')
        return
    coordinates = f'p{worker.pcp_rank}-t{worker.tp_rank}-d{worker.dcp_rank}-s{worker.pp_rank}'
    budget = int(os.environ.get('FRC_READER_LOCAL_BYTES', str(GIB)))
    if not 0 < budget <= GIB:
        raise ValueError('reader-local budget must be positive and at most 1 GiB per worker')
    state = LocalReader(backend, backend.get, groups, coordinates, os.environ['FRC_READER_LOCAL_SCOPE'],
                        budget, os.environ['FRC_READER_LOCAL_STATS'], ReplicateConfig, int(L2G))
    backend._frc_reader_local = state
    backend.get = state.get
    LOG.info('Reader-local DRAM copies enabled rank=%s groups=%s budget=%d', coordinates, groups, budget)
