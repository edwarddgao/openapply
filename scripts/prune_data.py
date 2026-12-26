#!/usr/bin/env python3
"""Free disk space by deleting old local data/date=* snapshots that are safely published.

    python scripts/prune_data.py                  # show what would go
    python scripts/prune_data.py --delete         # delete it

Keeps the newest --keep dates and every date the Hugging Face dataset does not hold with
data for each source the local copy has. A published copy is not byte-identical: the
nightly local refresh keeps only recent, role-like Workday/SmartRecruiters postings.
"""
import argparse, shutil, sys
from pathlib import Path

def plan(local: dict, published: dict, keep: int) -> tuple:
    """(dates to delete, dates kept because their only complete copy is local)"""
    old = sorted(local)[:-keep] if keep else sorted(local)
    safe = [d for d in old if local[d] and local[d] <= published.get(d, set())]
    return safe, [d for d in old if d not in safe]

def published_sources(repo_id: str) -> dict:
    from huggingface_hub import HfApi
    found: dict = {}
    for path in HfApi().list_repo_files(repo_id, repo_type='dataset'):
        parts = path.split('/')   # data/date=.../source=.../part-0.parquet
        if len(parts) == 4 and parts[1].startswith('date=') and path.endswith('.parquet'):
            found.setdefault(parts[1][5:], set()).add(parts[2])
    return found

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--data-dir', type=Path, default=Path(__file__).resolve().parents[1] / 'data')
    ap.add_argument('--keep', type=int, default=30, help='newest dates to keep (default 30, minimum 8)')
    ap.add_argument('--repo-id', default='edwarddgao/open-apply-jobs')
    ap.add_argument('--delete', action='store_true')
    args = ap.parse_args()
    if args.keep < 8:   # the nightly run falls back up to a week when a source fails
        ap.error('--keep must be at least 8')
    local = {p.name[5:]: {s.name for s in p.glob('source=*')} for p in args.data_dir.glob('date=*') if p.is_dir()}
    safe, only_here = plan(local, published_sources(args.repo_id), args.keep)
    size = 0
    for date in safe:
        folder = args.data_dir / f'date={date}'
        size += sum(f.stat().st_size for f in folder.rglob('*') if f.is_file())
        if args.delete:
            shutil.rmtree(folder)
    verb = 'deleted' if args.delete else 'would delete'
    print(f'{verb} {len(safe)} of {len(local)} dates, {size / 1024**3:.1f} GB' + (f' ({safe[0]} to {safe[-1]})' if safe else ''))
    if only_here:
        print(f'kept {len(only_here)} older dates with data that is not published: {", ".join(only_here)}')
    return 0

if __name__ == '__main__':
    sys.exit(main())
