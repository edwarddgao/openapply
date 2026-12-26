#!/usr/bin/env python3
"""Upload a date-partitioned Parquet tree to a HuggingFace dataset repo.

Timestamped layout means each run uploads ONE new date= directory;
previous days stay in the repo untouched. History is preserved for
time-series consumers.

Env: HF_TOKEN (required), HF_REPO_ID (default: edwarddgao/open-apply-jobs)
"""
import argparse, os, sys, time
from pathlib import Path
from datetime import datetime, timezone
from huggingface_hub import HfApi

def publish(api, args, src):
    api.create_repo(repo_id=args.repo_id, repo_type='dataset', exist_ok=True)
    # delete existing files under this date so repeat runs don't accumulate
    # UUID-named parquet files alongside old ones (parquet writers emit unique
    # filenames per run; without delete_patterns consumers would see duplicates)
    api.upload_folder(
        folder_path=str(src),
        path_in_repo=f'data/date={args.date}',
        repo_id=args.repo_id,
        repo_type='dataset',
        commit_message=f'daily refresh {args.date}',
        delete_patterns=[f'data/date={args.date}/**'],
    )
    # Outside data/ so the dataset loader never reads it as rows.
    if args.stats and Path(args.stats).exists():
        api.upload_file(path_or_fileobj=args.stats, path_in_repo=f'stats/date={args.date}.json',
                        repo_id=args.repo_id, repo_type='dataset', commit_message=f'refresh stats {args.date}')
    # The card documents the schema, so republish it with the data it describes.
    card = Path(__file__).resolve().parent.parent / 'dataset_card.md'
    if card.exists():
        api.upload_file(path_or_fileobj=str(card), path_in_repo='README.md', repo_id=args.repo_id,
                        repo_type='dataset', commit_message=f'dataset card ({args.date})')

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('data_dir', help='parquet root (contains date=YYYY-MM-DD/...)')
    ap.add_argument('--date', default=datetime.now(timezone.utc).strftime('%Y-%m-%d'))
    ap.add_argument('--repo-id', default=os.environ.get('HF_REPO_ID', 'edwarddgao/open-apply-jobs'))
    ap.add_argument('--stats', default='', help='oa_adapter.py --stats file, published as stats/date=YYYY-MM-DD.json')
    args = ap.parse_args()

    token = os.environ.get('HF_TOKEN')
    if not token:
        sys.exit('HF_TOKEN env var required')

    src = Path(args.data_dir) / f'date={args.date}'
    if not src.exists():
        sys.exit(f'{src} does not exist')

    api = HfApi(token=token)
    # Uploading a day again replaces it, so a transient Hub error is safe to retry.
    for wait in (30, 120, 0):
        try:
            publish(api, args, src)
            break
        except Exception as e:
            if not wait: raise
            print(f'publish failed ({type(e).__name__}: {e}); retrying in {wait}s', file=sys.stderr)
            time.sleep(wait)
    print(f'published → https://huggingface.co/datasets/{args.repo_id}')

if __name__ == '__main__':
    main()
