"""AIO-Lake single-writer Delta Lake benchmark."""
import argparse
from contextlib import contextmanager
import hashlib
import io
import itertools
import json
import os
from pathlib import Path
import platform
import random
import shutil
import statistics
import subprocess
import sys
import time
from threading import Thread

import boto3
from botocore.config import Config
import deltalake
from deltalake import DeltaTable, write_deltalake
from moto.server import create_backend_app
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from waitress import create_server

BUCKET = 'aio-lake-benchmark'
SHARDS = 8
COLD, HOT = 0, 1
STATES = tuple(itertools.product((COLD, HOT), (False, True)))
SHARD_IDS = np.arange(SHARDS)
JOINT_CONFIGS = np.asarray(list(itertools.product(range(len(STATES)), repeat=SHARDS)),
                           dtype=np.uint8)
POLICIES = ('static', 'index', 'tier', 'independent', 'joint')
URL = 'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet'


def seconds():
    return time.perf_counter()


def checksum(data):
    return hashlib.sha256(data).hexdigest()


def atomic_json(path, value):
    staging = path.with_suffix('.tmp')
    with staging.open('w') as stream:
        json.dump(value, stream, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    staging.replace(path)


class MeteredFile(io.RawIOBase):
    def __init__(self, store, tier, key, size):
        super().__init__()
        self.store, self.tier, self.key, self.size = store, tier, key, size
        self.position = self.bytes = self.requests = 0
        self.local = None
        if tier == HOT:
            self.local = (store.hot / key).open('rb')

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=0):
        self.position = (0, self.position, self.size)[whence] + offset
        return self.position

    def read(self, size=-1):
        end = self.size if size < 0 else min(self.size, self.position + size)
        if end <= self.position:
            return b''
        if self.local:
            self.local.seek(self.position)
            data = self.local.read(end - self.position)
        else:
            response = self.store.s3.get_object(
                Bucket=BUCKET, Key=self.key, Range=f'bytes={self.position}-{end - 1}')
            with response['Body'] as body:
                data = body.read()
            self.requests += 1
        self.position += len(data)
        self.bytes += len(data)
        return data

    def close(self):
        if self.local:
            self.local.close()
        super().close()


class Store:
    def __init__(self, root, endpoint):
        self.hot = root / 'hot'
        self.hot.mkdir()
        self.endpoint = endpoint
        self.options = {
            'AWS_ACCESS_KEY_ID': 'benchmark', 'AWS_SECRET_ACCESS_KEY': 'benchmark',
            'AWS_REGION': 'us-east-1', 'AWS_ENDPOINT_URL': endpoint,
            'AWS_ALLOW_HTTP': 'true',
        }
        self.s3 = boto3.client(
            's3', endpoint_url=endpoint, aws_access_key_id='benchmark',
            aws_secret_access_key='benchmark', region_name='us-east-1',
            config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 0}))
        self.s3.create_bucket(Bucket=BUCKET)
        self.files = {}
        self.indexes = {}

    def put(self, tier, key, data):
        if tier == HOT:
            target = self.hot / key
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        else:
            self.s3.put_object(Bucket=BUCKET, Key=key, Body=data)

    def get(self, tier, key):
        if tier == HOT:
            return (self.hot / key).read_bytes()
        with self.s3.get_object(Bucket=BUCKET, Key=key)['Body'] as body:
            return body.read()

    def delete(self, tier, key):
        if tier == HOT:
            (self.hot / key).unlink()
        else:
            self.s3.delete_object(Bucket=BUCKET, Key=key)

    def delta(self, tier, shard):
        if tier == HOT:
            dt = DeltaTable(str(self.hot / str(shard)))
        else:
            dt = DeltaTable(f's3://{BUCKET}/{shard}', storage_options=self.options)
        return sorted(f'{shard}/{uri.rsplit("/", 1)[-1]}' for uri in dt.file_uris())

    def load(self, input_file, staging):
        taxi = pq.read_table(input_file, columns=[
            'tpep_pickup_datetime', 'PULocationID', 'DOLocationID', 'total_amount'])
        stamp = taxi['tpep_pickup_datetime']
        valid = pc.and_kleene(pc.equal(pc.year(stamp), 2024), pc.equal(pc.month(stamp), 1))
        taxi = taxi.filter(valid).drop_null()
        day = pc.day(taxi['tpep_pickup_datetime']).to_numpy()
        cents = pc.cast(pc.round(pc.multiply(taxi['total_amount'], 100)), pa.int64())
        data = pa.table({'pickup': taxi['PULocationID'], 'dropoff': taxi['DOLocationID'],
                         'cents': cents})
        for shard in range(SHARDS):
            rows = data.filter(pa.array((day - 1) // 4 == shard)).sort_by('dropoff')
            source = staging / str(shard)
            write_deltalake(source, rows, writer_properties=deltalake.WriterProperties(
                max_row_group_size=8192, statistics_truncate_length=32))
            remote = {}
            for path in sorted(source.rglob('*')):
                if path.is_file():
                    key = f'{shard}/{path.relative_to(source).as_posix()}'
                    payload = path.read_bytes()
                    self.put(COLD, key, payload)
                    remote[key] = len(payload)
            self.files[shard] = remote
            if set(self.delta(COLD, shard)) != {k for k in remote if k.endswith('.parquet')}:
                raise RuntimeError('Delta snapshot does not match uploaded objects')
        return data.num_rows

    def build_index(self, shard, tier):
        start = seconds()
        postings = {}
        read_bytes = requests = 0
        for key in self.files[shard]:
            if not key.endswith('.parquet'):
                continue
            with MeteredFile(self, tier, key, self.files[shard][key]) as stream:
                reader = pq.ParquetFile(stream, pre_buffer=True)
                pickups = reader.read(columns=['pickup'], use_threads=False)['pickup']
                offset = 0
                for group in range(reader.num_row_groups):
                    row_count = reader.metadata.row_group(group).num_rows
                    zones = pc.unique(pickups.slice(offset, row_count))
                    for zone in zones.to_pylist():
                        postings.setdefault(str(zone), {}).setdefault(key, []).append(group)
                    offset += row_count
                read_bytes += stream.bytes
                requests += stream.requests
        payload = json.dumps(postings, separators=(',', ':'), sort_keys=True).encode()
        self.indexes[shard] = postings
        return payload, seconds() - start, read_bytes, requests

    def query(self, shard, tier, indexed, zone):
        start = seconds()
        count = total = read_bytes = requests = 0
        columns = ['cents'] if zone is None else ['pickup', 'cents']
        postings = self.indexes[shard].get(str(zone), {}) if indexed and zone is not None else None
        for key, size in self.files[shard].items():
            if not key.endswith('.parquet') or (postings is not None and key not in postings):
                continue
            with MeteredFile(self, tier, key, size) as stream:
                reader = pq.ParquetFile(stream, pre_buffer=True)
                if postings is not None:
                    groups = postings[key]
                elif zone is None:
                    groups = range(reader.num_row_groups)
                else:
                    groups = []
                    for group in range(reader.num_row_groups):
                        stats = reader.metadata.row_group(group).column(0).statistics
                        if stats is None or not stats.has_min_max or stats.min <= zone <= stats.max:
                            groups.append(group)
                rows = reader.read_row_groups(groups, columns=columns, use_threads=False)
                if zone is not None:
                    rows = rows.filter(pc.equal(rows['pickup'], zone))
                count += rows.num_rows
                total += pc.sum(rows['cents']).as_py() or 0
                read_bytes += stream.bytes
                requests += stream.requests
        return (count, total), seconds() - start, read_bytes, requests

    @contextmanager
    def staged_copy(self, shard, source, target, retained=None):
        start = seconds()
        copied = []
        try:
            for key in self.files[shard]:
                payload = self.get(source, key)
                copied.append(key)
                self.put(target, key, payload)
                if checksum(payload) != checksum(self.get(target, key)):
                    raise RuntimeError(f'Checksum mismatch for {key}')
            if self.delta(source, shard) != self.delta(target, shard):
                raise RuntimeError('Destination Delta snapshot differs')
            yield seconds() - start, sum(self.files[shard].values()), len(copied)
        finally:
            if retained is None or shard not in retained:
                for key in copied:
                    self.delete(target, key)


def estimate(calibration, shard, state, horizon, profile, build, runs, current):
    # Millisecond-equivalent resource objective. Coefficients are study parameters.
    samples = []
    for block in calibration[shard][state]:
        cost = 0.0
        for weight, (_, elapsed, byte_count, requests) in zip(profile, block):
            cost += weight * (elapsed * 1000 + byte_count / 1_000_000 + requests * 0.05)
        samples.append(horizon * cost)
    tier, indexed = state
    old_tier, old_indexed = current
    storage = runs[shard][tier][1] / 1_000_000 * (0.5 if tier == HOT else 0.05)
    if indexed:
        storage += build[shard][tier][1] / 1_000_000
    migration = runs[shard][tier][0] * 1000 if old_tier != tier else 0
    indexing = build[shard][tier][0] * 1000 if indexed and not old_indexed else 0
    return np.asarray(samples) + storage + migration + indexing


def optimize(policy, current, costs, hot_bytes, index_bytes):
    if policy == 'static':
        return current, 0.0, 0.0

    active_ids = np.asarray([STATES.index(state) for state in current])
    matrix = np.stack([[costs[i][state] for state in STATES] for i in SHARD_IDS])
    active = matrix[SHARD_IDS, active_ids]
    improvements = active[:, None, :] - matrix

    def search(mode):
        candidates = JOINT_CONFIGS
        if mode != 'joint':
            shift = 1 if mode == 'index' else 0
            fixed = candidates >> shift if shift else candidates & 1
            original = active_ids >> shift if shift else active_ids & 1
            candidates = candidates[np.all(fixed == original, axis=1)]
        hot = candidates >> 1
        indexed = candidates & 1
        within_budget = ((hot @ hot_bytes <= 2 * max(hot_bytes))
                         & (indexed @ index_bytes <= 4 * max(index_bytes))
                         & (np.count_nonzero(hot != (active_ids >> 1), axis=1) <= 4))
        feasible = candidates[within_budget]
        gains = improvements[SHARD_IDS, feasible].sum(axis=1)
        means = gains.mean(axis=1)
        # Empirical lower quartile is a conservative heuristic, without coverage claims.
        lowers = np.quantile(gains, 0.25, axis=1)
        eligible = np.flatnonzero(lowers > 2)
        if len(eligible) == 0:
            return 0.0, current, 0.0
        best = eligible[np.argmax(means[eligible])]
        configuration = tuple(STATES[i] for i in feasible[best])
        return float(means[best]), configuration, float(lowers[best])

    if policy == 'independent':
        _, index, _ = search('index')
        _, tier, _ = search('tier')
        candidate = tuple((a[0], b[1]) for a, b in zip(tier, index))
        gains = sum(old - costs[i][state]
                    for i, (old, state) in enumerate(zip(active, candidate)))
        return candidate, float(np.mean(gains)), float(np.quantile(gains, 0.25))
    mean, candidate, lower = search(policy)
    return candidate, mean, lower


def transition(store, root, current, candidate, expected, inject=False):
    from contextlib import ExitStack
    if current == candidate and not inject:
        return {'seconds': 0.0, 'operations': [], 'rollback': False}
    catalog = root / 'active.json'
    operations = []
    started = seconds()
    try:
        with ExitStack() as stages:
            created = []
            retained = set()
            try:
                for shard, (old, new) in enumerate(zip(current, candidate)):
                    if old[0] != new[0]:
                        start = seconds()
                        elapsed, size, objects = stages.enter_context(
                            store.staged_copy(shard, old[0], new[0], retained))
                        operations.append({'kind': 'migration', 'shard': shard,
                                           'seconds': elapsed, 'bytes': size, 'objects': objects,
                                           'range_gets': 0, 'elapsed_stage_seconds': seconds() - start})
                    if new[1] and not old[1]:
                        payload, elapsed, size, requests = store.build_index(shard, new[0])
                        path = root / f'index-{shard}.json'
                        path.write_bytes(payload)
                        created.append(path)
                        operations.append({'kind': 'index_build', 'shard': shard,
                                           'seconds': elapsed, 'bytes': size,
                                           'range_gets': requests,
                                           'index_bytes': len(payload)})
                # The manifest is tentative until the post-publication probe passes.
                atomic_json(catalog, candidate)
                if inject:
                    raise RuntimeError('injected post-publication failure')
                selected = json.loads(catalog.read_text())
                for shard, state in enumerate(selected):
                    if store.query(shard, *state, 161)[0] != expected[shard][161]:
                        raise RuntimeError('post-publication query validation failed')
            except Exception:
                atomic_json(catalog, current)
                for path in created:
                    path.unlink()
                    store.indexes.pop(int(path.stem.split('-')[1]), None)
                raise
            # Keep verified destinations after publishing the active catalog.
            retained.update(shard for shard, (old, new) in enumerate(zip(current, candidate))
                            if old[0] != new[0])
            for shard, (old, new) in enumerate(zip(current, candidate)):
                if old[1] and not new[1]:
                    (root / f'index-{shard}.json').unlink()
                    store.indexes.pop(shard, None)
        for shard, (old, new) in enumerate(zip(current, candidate)):
            if old[0] != new[0]:
                for key in store.files[shard]:
                    store.delete(old[0], key)
    except RuntimeError as exc:
        if not inject or str(exc) != 'injected post-publication failure':
            raise
        if json.loads(catalog.read_text()) != [list(state) for state in current]:
            raise RuntimeError('Rollback did not restore the previous catalog') from exc
        for shard, state in enumerate(current):
            if store.delta(state[0], shard) != sorted(
                    key for key in store.files[shard] if key.endswith('.parquet')):
                raise RuntimeError('Rollback source snapshot is unavailable') from exc
            if store.query(shard, *state, 161)[0] != expected[shard][161]:
                raise RuntimeError('Rollback changed the query result') from exc
    return {'seconds': seconds() - started, 'operations': operations, 'rollback': inject}

ZONES = (2, 161, None)
PROFILES = ((0.8, 0.1, 0.1), (0.35, 0.50, 0.15), (0.10, 0.15, 0.75))


def trial(args):
    rng = random.Random(args.seed)
    server = create_server(create_backend_app('s3'), host='127.0.0.1', port=0)
    # The dedicated trial process releases the loopback sockets when it exits.
    Thread(target=server.run, daemon=True).start()
    port = server.effective_port
    root = args.output
    root.mkdir()
    store = Store(root, f'http://127.0.0.1:{port}')
    row_count = store.load(args.input, root / 'staging')
    shutil.rmtree(root / 'staging')
    calibration, move, build, expected = {}, {}, {}, {}
    # Independent query oracle uses Arrow filters over the Delta snapshot.
    for shard in range(SHARDS):
        remote = DeltaTable(f's3://{BUCKET}/{shard}', storage_options=store.options)
        rows = remote.to_pyarrow_table(columns=['pickup', 'cents'])
        expected[shard] = {}
        for zone in ZONES:
            subset = rows if zone is None else rows.filter(pc.equal(rows['pickup'], zone))
            expected[shard][zone] = (subset.num_rows, pc.sum(subset['cents']).as_py() or 0)
        payload, elapsed, _, _ = store.build_index(shard, COLD)
        build[shard] = {COLD: (elapsed, len(payload))}
        with store.staged_copy(shard, COLD, HOT) as measure:
            move[shard] = {HOT: measure}
            payload, elapsed, _, _ = store.build_index(shard, HOT)
            build[shard][HOT] = (elapsed, len(payload))
            calibration[shard] = {state: [] for state in STATES}
            for _ in range(3):
                for state in rng.sample(STATES, len(STATES)):
                    block = [store.query(shard, *state, zone) for zone in ZONES]
                    if [row[0] for row in block] != list(expected[shard].values()):
                        raise RuntimeError('Calibration query result differs from oracle')
                    calibration[shard][state].append(block)
        # Keep the locally staged snapshot while timing a verified copy back to S3.
        with store.staged_copy(shard, COLD, HOT):
            for key in store.files[shard]:
                store.delete(COLD, key)
            with store.staged_copy(shard, HOT, COLD) as measure:
                move[shard][COLD] = measure
            for key in store.files[shard]:
                store.put(COLD, key, store.get(HOT, key))
        store.indexes.pop(shard)
    with (root / 'calibration.json').open('w') as stream:
        json.dump({'states': STATES, 'rows': row_count, 'moves': move, 'builds': build,
                   'measurements': {k: list(v.values()) for k, v in calibration.items()}}, stream)

    initial = ((COLD, False),) * SHARDS
    traces = []
    for phase in range(3):
        profile = PROFILES[phase]
        focus = (phase * 2, phase * 2 + 1)
        counts = [args.load_multiplier * (16 if shard in focus else 3)
                  for shard in range(SHARDS)]
        trace = [(shard, zone) for shard, count in enumerate(counts)
                 for zone in rng.choices(ZONES, weights=profile, k=count)]
        rng.shuffle(trace)
        traces.append((profile, counts, trace))

    with (root / 'trial.jsonl').open('w', buffering=1) as stream:
        for policy in rng.sample(POLICIES, len(POLICIES)):
            current = initial
            atomic_json(root / 'active.json', current)
            if policy == 'joint':
                fault = ((HOT, True),) + initial[1:]
                failure = transition(store, root, current, fault, expected, inject=True)
                stream.write(json.dumps({'policy': policy, 'phase': 'fault', **failure}) + '\n')
            for phase, (profile, counts, trace) in enumerate(traces):
                start = seconds()
                costs = [{state: estimate(calibration, shard, state, counts[shard], profile,
                                          build, move, current[shard])
                          for state in STATES} for shard in range(SHARDS)]
                candidate, gain, lower = optimize(policy, current, costs,
                                                  [move[i][HOT][1] for i in range(SHARDS)],
                                                  [build[i][HOT][1] for i in range(SHARDS)])
                solve = seconds() - start
                change = transition(store, root, current, candidate, expected)
                measurements = []
                for shard, zone in trace:
                    chosen = json.loads((root / 'active.json').read_text())[shard]
                    result, elapsed, size, requests = store.query(shard, *chosen, zone)
                    if result != expected[shard][zone]:
                        raise RuntimeError('Replay query result differs from oracle')
                    measurements.append({'shard': shard, 'zone': zone, 'seconds': elapsed,
                                         'bytes': size, 'range_gets': requests, 'result': result})
                stream.write(json.dumps({'phase': phase, 'policy': policy, 'state': candidate,
                                         'gain_ms': gain, 'lower_quartile_ms': lower,
                                         'solve_seconds': solve, **change,
                                         'queries': measurements}) + '\n')
                current = candidate
            transition(store, root, current, initial, expected)


def summarize(output):
    trials = sorted(output.glob('trial-*/trial.jsonl'))
    summary = {'trial_count': len(trials), 'policies': {}, 'rollbacks': []}
    for path in trials:
        observations = {key: [] for key in POLICIES}
        for line in path.read_text().splitlines():
            record = json.loads(line)
            if record['phase'] == 'fault':
                summary['rollbacks'].append(record['seconds'] * 1000)
                continue
            observations[record['policy']].append(record)
        for policy, phases in observations.items():
            if len(phases) != 3:
                raise RuntimeError(f'Incomplete trial {path}: {policy}')
            queries = [q for phase in phases for q in phase['queries']]
            operations = [op for phase in phases for op in phase['operations']]
            migrations = [op for op in operations if op['kind'] == 'migration']
            indexes = [op for op in operations if op['kind'] == 'index_build']
            timings = [q['seconds'] * 1000 for q in queries]
            summary['policies'].setdefault(policy, []).append({
                'p50_ms': statistics.median(timings), 'p95_ms': float(np.quantile(timings, 0.95)),
                'query_seconds': sum(q['seconds'] for q in queries),
                'query_bytes': sum(q['bytes'] for q in queries),
                'range_gets': sum(q['range_gets'] for q in queries),
                'moves': len(migrations), 'migration_bytes': sum(op['bytes'] for op in migrations),
                'migration_seconds': sum(op['seconds'] for op in migrations),
                'index_builds': len(indexes), 'index_seconds': sum(op['seconds'] for op in indexes),
                'transition_seconds': sum(phase['seconds'] for phase in phases),
                'solve_seconds': sum(phase['solve_seconds'] for phase in phases),
                'queries': len(queries),
            })
    medians = {policy: {field: statistics.median(row[field] for row in rows)
                        for field in rows[0]} for policy, rows in summary['policies'].items()}
    atomic_json(output / 'summary.json', {**summary, 'medians': medians})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--trials', type=int, default=5)
    parser.add_argument('--load-multiplier', type=int, default=1)
    parser.add_argument('--seed', type=int)
    args = parser.parse_args()
    if args.trials < 1 or args.load_multiplier < 1:
        parser.error('trial count and load multiplier must be positive')
    if args.seed is not None:
        trial(args)
        return
    args.output.mkdir(parents=True)
    atomic_json(args.output / 'environment.json', {
        'python': sys.version, 'os': platform.platform(), 'machine': platform.machine(),
        'cpu_count': os.cpu_count(), 'processor': platform.processor(),
        'deltalake': deltalake.__version__,
        'pyarrow': pa.__version__, 'boto3': boto3.__version__,
        'numpy': np.__version__, 'dataset_url': URL,
        'dataset_sha256': checksum(args.input.read_bytes()),
        'seed_sequence': list(range(7319, 7319 + args.trials)),
        'load_multiplier': args.load_multiplier,
    })
    for index in range(args.trials):
        child = args.output / f'trial-{index + 1}'
        print(f'Trial {index + 1} of {args.trials}', flush=True)
        subprocess.run([sys.executable, __file__, '--input', str(args.input), '--output',
                        str(child), '--seed', str(7319 + index), '--load-multiplier',
                        str(args.load_multiplier)], check=True)
        shutil.rmtree(child / 'hot')
        (child / 'active.json').unlink()
    summarize(args.output)


if __name__ == '__main__':
    main()
