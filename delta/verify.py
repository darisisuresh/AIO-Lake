"""Verify the packaged benchmark evidence without installing its runtime dependencies."""
import argparse
from collections import Counter
import json
import math
from pathlib import Path
import statistics


def check(condition, message):
    if not condition:
        raise ValueError(message)


def validate(evidence):
    summary = json.loads((evidence / 'summary.json').read_text())
    paths = sorted(evidence.glob('trial-*/trial.jsonl'))
    environment = json.loads((evidence / 'environment.json').read_text())
    check(len(paths) == summary['trial_count'] == len(environment['seed_sequence']),
          'Independent trial count does not match the environment')
    check(len(summary['rollbacks']) == len(paths), 'Expected one verified rollback per trial')
    for trial_index, path in enumerate(paths):
        raw = [json.loads(line) for line in path.read_text().splitlines()]
        calibration = json.loads(path.with_name('calibration.json').read_text())
        check(calibration['rows'] > 0 and len(calibration['measurements']) == 8,
              f'{path}: Invalid calibration')
        check(all(len(state) == 3 for shard in calibration['measurements'].values()
                  for state in shard), f'{path}: Missing calibration blocks')
        phases = [record for record in raw if record['phase'] != 'fault']
        check(Counter((phase['policy'], phase['phase']) for phase in phases) ==
              Counter({(policy, phase): 1 for policy in summary['policies'] for phase in range(3)}),
              f'{path}: Missing or duplicate policy phases')
        faults = [row for row in raw if row.get('rollback')]
        check(len(faults) == 1 and faults[0]['policy'] == 'joint' and faults[0]['phase'] == 'fault'
              and math.isclose(faults[0]['seconds'] * 1000, summary['rollbacks'][trial_index]),
              f'{path}: Failed rollback evidence')
        for phase in range(3):
            signatures = [[(q['shard'], q['zone'], q['result']) for q in record['queries']]
                          for record in phases if record['phase'] == phase]
            check(len(signatures[0]) == 50 * environment.get('load_multiplier', 1) and all(item == signatures[0] for item in signatures),
                  f'{path}: Policy replay query or result mismatch')
        hot_bytes = {int(i): values['1'][1] for i, values in calibration['moves'].items()}
        index_bytes = {int(i): values['1'][1] for i, values in calibration['builds'].items()}
        for policy in summary['policies']:
            records = sorted((row for row in phases if row['policy'] == policy),
                             key=lambda row: row['phase'])
            previous = [[0, False]] * 8
            for phase in records:
                state = phase['state']
                moved = [i for i, (old, new) in enumerate(zip(previous, state)) if old[0] != new[0]]
                materialized = [i for i, (old, new) in enumerate(zip(previous, state))
                                if not old[1] and new[1]]
                check(sum(hot_bytes[i] for i, choice in enumerate(state) if choice[0])
                      <= 2 * max(hot_bytes.values()) and len(moved) <= 4,
                      f'{path}: Hot space or movement budget exceeded')
                check(sum(index_bytes[i] for i, choice in enumerate(state) if choice[1])
                      <= 4 * max(index_bytes.values()), f'{path}: Index budget exceeded')
                check(moved == [op['shard'] for op in phase['operations'] if op['kind'] == 'migration']
                      and materialized == [op['shard'] for op in phase['operations']
                                           if op['kind'] == 'index_build'],
                      f'{path}: State transition differs from operation log')
                previous = state
            queries = [q for row in records for q in row['queries']]
            elapsed = sorted(q['seconds'] * 1000 for q in queries)
            summary_row = summary['policies'][policy][trial_index]
            quantile = (len(elapsed) - 1) * 0.95
            left = int(quantile)
            p95 = elapsed[left] + (quantile - left) * (elapsed[left + 1] - elapsed[left])
            operations = [op for row in records for op in row['operations']]
            moves = [op for op in operations if op['kind'] == 'migration']
            builds = [op for op in operations if op['kind'] == 'index_build']
            recomputed = {
                'p50_ms': statistics.median(elapsed), 'p95_ms': p95,
                'query_seconds': sum(x['seconds'] for x in queries),
                'query_bytes': sum(x['bytes'] for x in queries),
                'range_gets': sum(x['range_gets'] for x in queries),
                'moves': len(moves), 'migration_bytes': sum(x['bytes'] for x in moves),
                'migration_seconds': sum(x['seconds'] for x in moves),
                'index_builds': len(builds), 'index_seconds': sum(x['seconds'] for x in builds),
                'transition_seconds': sum(x['seconds'] for x in records),
                'solve_seconds': sum(x['solve_seconds'] for x in records),
                'queries': len(queries),
            }
            check(all(math.isclose(summary_row[k], v) for k, v in recomputed.items()),
                  f'{path}: Incorrect reported summary for {policy}')
    for policy, policy_rows in summary['policies'].items():
        check(all(math.isclose(value, statistics.median(x[field] for x in policy_rows))
                  for field, value in summary['medians'][policy].items()),
              f'Median summary mismatch for {policy}')
    print(f'Verified {len(paths)} trials, {len(summary["policies"])} policies, '
          f'{len(summary["rollbacks"])} rollbacks, and all reported aggregates.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    validate(parser.parse_args().evidence)
