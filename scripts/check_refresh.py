#!/usr/bin/env python3
"""Fail when a dataset refresh lost a large part of any source.

Reads the --stats file oa_adapter.py writes. Missing boards (404 and the like) are not
counted; anything else is a fetch that went wrong. Used as the last step of the
daily-refresh workflow, after publishing, so partial data still goes out but the run
turns red. Before this, Rippling was absent from the published dataset for days and
about 70% of Workday tenants failed daily, all on green runs (December 2026).
"""
import argparse, json, os, sys

def problems(stats: dict, expected: list, max_failed: float) -> list:
    found = []
    for source in expected:
        s = stats.get(source)
        if not s or not s.get('jobs'):
            found.append(f'{source}: no jobs at all' + (f" ({top_errors(s)})" if s else ''))
            continue
        # Boards filled in from an earlier run are in the data, so they are not a loss.
        live = s.get('tenants_ok', 0) + s.get('tenants_err', 0) - s.get('tenants_gone', 0)
        broken = live - s.get('tenants_ok', 0) - s.get('tenants_carried', 0)
        if live and broken / live > max_failed:
            found.append(f'{source}: {broken} of {live} live tenants failed ({top_errors(s)})')
    return found

def top_errors(s: dict) -> str:
    kinds = sorted((s.get('errors') or {}).items(), key=lambda kv: -kv[1])[:3]
    return ', '.join(f'{kind} x{n}' for kind, n in kinds) or 'no error detail'

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('stats')
    ap.add_argument('--expect', default='greenhouse,lever,ashby,rippling,gem,workday,smartrecruiters,workable,oracle,'
                    'eightfold,successfactors,amazon,meta,apple,ibm,tiktok,bytedance')
    ap.add_argument('--warn-only', default='', help='sources known to be missing: report them without failing')
    ap.add_argument('--max-failed', type=float, default=0.25, help='tolerated share of live tenants failing')
    args = ap.parse_args()
    try:
        with open(args.stats) as f: stats = json.load(f)
    except (OSError, ValueError) as e:
        print(f'::error::no usable refresh stats: {e}'); return 1
    found = problems(stats, args.expect.split(','), args.max_failed)
    known = set(filter(None, args.warn_only.split(',')))
    failures = [line for line in found if line.split(':')[0] not in known]
    for line in found:
        print(f"::{'error' if line in failures else 'warning'} title=Incomplete dataset refresh::{line}")
    if summary := os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(summary, 'a') as f:
            f.write('\n| source | ok | failed | gone | carried over | jobs |\n|---|---|---|---|---|---|\n')
            for source, s in sorted(stats.items()):
                gone, carried = s.get('tenants_gone', 0), s.get('tenants_carried', 0)
                f.write(f"| {source} | {s['tenants_ok']} | {s['tenants_err'] - gone - carried} | {gone} | {carried} | {s['jobs']} |\n")
    print('refresh incomplete' if failures else 'refresh complete')
    return 1 if failures else 0

if __name__ == '__main__':
    sys.exit(main())
