# open-apply

An open dataset of active job postings, refreshed daily from public ATS APIs.

- **Dataset:** https://huggingface.co/datasets/edwarddgao/open-apply-jobs (see HF for current row counts)
- **Sources:** Greenhouse, Lever, Ashby, Rippling, Gem, Workday, SmartRecruiters, Workable, Oracle Recruiting Cloud, Eightfold, SuccessFactors, and the career sites of Amazon, Meta, Apple, IBM, TikTok and ByteDance
- **Refresh:** raw dataset daily at 06:00 UTC via GitHub Actions

## Demo

Powers an automated job-application agent that fills ATS forms via Claude-Code-spawned subagents.

[![Demo video](https://img.youtube.com/vi/MiDGBzrxSNk/maxresdefault.jpg)](https://youtu.be/MiDGBzrxSNk?si=C9HVTmRYluw_w2gM)

## Pipeline

```
slugs/cc_{ats}_FINAL.txt  →  oa_adapter.py  →  jobs.jsonl
                                                    │
                                                    ▼
                                      scripts/jsonl_to_parquet.py
                                                    │
                                                    ▼
                                      data/date=YYYY-MM-DD/source={ats}/
                                                    │
                                                    ▼
                                      scripts/publish_hf.py
                                                    │
                                                    ▼
                               huggingface.co/datasets/...
```

1. **Adapters** fan out across ~30k tenant slugs via `ThreadPoolExecutor`, hitting the public JSON endpoint for each ATS.
2. **Conversion** groups records into Hive-partitioned Parquet (`date=/source=`) via `pq.write_to_dataset`.
3. **Publish** uploads the day's partition folder to HuggingFace Datasets, preserving previous days as a time-series.

## Sources

| ATS | Endpoint pattern |
|---|---|
| Greenhouse | `https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true` |
| Lever | `https://api.lever.co/v0/postings/{slug}?mode=json` |
| Ashby | `https://api.ashbyhq.com/posting-api/job-board/{slug}?includeCompensation=true` |
| Rippling | `https://ats.rippling.com/api/v2/board/{slug}/jobs` |
| Gem | `https://api.gem.com/job_board/v0/{slug}/job_posts/` |
| Workday | `https://{tenant}.{dc}.myworkdayjobs.com/wday/cxs/{tenant}/{site}/jobs` |
| SmartRecruiters | `https://api.smartrecruiters.com/v1/companies/{slug}/postings` |
| Workable | `https://www.workable.com/boards/workable.xml` (one feed for every board) |
| Oracle | `https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitions` |
| Eightfold | `https://{host}/api/pcsx/search?domain={domain}` (older sites: `/api/apply/v2/jobs`) |
| SuccessFactors | `https://{host}/googlefeed.xml` (every job of the site in one feed) |
| Amazon | `https://www.amazon.jobs/en/search.json` |
| Meta | `https://www.metacareers.com/jobsearch/sitemap.xml`, then each new job page |
| Apple | `https://jobs.apple.com/en-us/search` (JSON embedded in the page) |
| IBM | `https://www-api.ibm.com/search/api/v2` |
| TikTok, ByteDance | `/api/v1/public/supplier/search/job/posts` on `api.lifeattiktok.com`, `jobs.bytedance.com` |
| iCIMS (opt-in, `--ats icims`) | `https://{portal}.icims.com/jobs/search?in_iframe=1` (HTML) |

Workday and Eightfold throttle per client IP, so requests to each share one pace and a time budget
(`--paced-minutes`). Boards visited longest ago go first; a board a run does not reach keeps
its last good rows for up to 5 days (`--carry-over`).

Google is left out because its robots.txt disallows the job results pages, and employers whose
sites refuse the crawler (Tesla, JPMorgan and others) are left out too.

iCIMS is not in the daily run yet: its adapter was written from archived pages and still needs
a run against live portals.

All are public and need no login. Boards that have been gone for a week are re-checked
weekly instead of daily. The daily GitHub run publishes whatever it fetched, then fails if any
source is missing or lost more than 25% of its live tenants (`scripts/check_refresh.py`);
per-source counts are published next to the data as `stats/date=YYYY-MM-DD.json`.

## Slug discovery

Tenant slugs are harvested via Common Crawl CDX queries against `boards.greenhouse.io/*`, `jobs.lever.co/*`, `jobs.ashbyhq.com/*`, unioned across 5 recent crawl snapshots (~10k distinct tenants). Monthly re-runs catch new tenants organically — slugs are stable and companies rarely renumber their boards.
 The harvest runs weekly in GitHub Actions and commits to `origin/main`; the local overnight run fetches that ref and unions the new slugs into `slugs/` before each scrape, so the checkout never needs a manual pull to pick them up.

Simplify's public Typesense job index is another discovery source. The command below resolves representative job redirects, verifies missing tenants against the live ATS APIs, and appends only live slugs:

```bash
.venv/bin/python scripts/discover_slugs_simplify.py --write
```

## Schema

Records follow a subset of [schema.org JobPosting](https://schema.org/JobPosting):

| Field | Type | Notes |
|---|---|---|
| `id` | str | `{source}:{slug}:{native_id}` |
| `source` | str | `greenhouse` \| `lever` \| `ashby` \| `rippling` \| `gem` \| `workday` \| `smartrecruiters` \| `workable` \| `oracle` \| `eightfold` \| `successfactors` \| `amazon` \| `meta` \| `apple` \| `ibm` \| `tiktok` \| `bytedance` |
| `source_slug` | str | tenant slug on that ATS |
| `title` | str | |
| `apply_url` | str | canonical apply link |
| `description_html` | str? | ~100% populated |
| `employment_type` | str? | e.g. `FullTime`, `Contract` |
| `department` | str? | |
| `locations` | list[str] | |
| `remote` | bool? | inferred from location text if not structured |
| `posted_at` | ISO 8601? | Original publish/create timestamp where exposed (`first_published` for Greenhouse, `createdAt` for Lever, `publishedAt` for Ashby) |
| `updated_at` | ISO 8601? | Last updated timestamp where exposed (currently Greenhouse; sometimes absent for Lever/Ashby public APIs) |
| `salary_min` / `salary_max` | float? | 25–35% populated (Ashby/Lever expose structured comp; Greenhouse embeds in HTML) |
| `salary_currency` / `salary_period` | str? | |

### Timestamp semantics

Partitions published before the timestamp migration used a best-effort `posted_at` field. For Greenhouse rows in those historical partitions, `posted_at` was populated from `updated_at` when present, so it may represent the last modification time rather than the original publication time. New partitions populate `posted_at` from the original publish/create field and expose `updated_at` separately when the ATS provides it.

## Local run

Shortlist generation is intentionally local. It applies candidate-specific filters and must not block collection or publication of the public dataset.

```bash
pip install -r requirements.txt
python oa_adapter.py --workers 16 --out jobs.jsonl         # ~15 min
python scripts/jsonl_to_parquet.py jobs.jsonl data         # partition
python scripts/build_shortlist.py --data-dir data --date latest --out-dir shortlists
HF_TOKEN=... python scripts/publish_hf.py data             # upload
```

## Overnight applications

The local application pipeline can run every night through a persistent macOS
LaunchAgent without creating hosted agent tasks. It refreshes ATS data locally,
builds the candidate-specific shortlist, uses the application ledger to avoid
duplicates, and writes one end-of-run summary.

See [docs/overnight-automation.md](docs/overnight-automation.md) for setup,
pause/resume controls, logs, and failure recovery.

Each role agent runs in a sandbox with no network, no credentials and no view of the home
folder; see [scripts/agent_sandbox.py](scripts/agent_sandbox.py). To see which sources
actually lead to interviews, run `python scripts/replies.py --days 90`.

## Tests

```bash
python -m unittest discover -s tests
```

## Load the published data

```python
from datasets import load_dataset
ds = load_dataset('edwarddgao/open-apply-jobs')

# or with DuckDB
import duckdb
duckdb.sql("""
  SELECT source, COUNT(*) FROM read_parquet(
    'hf://datasets/edwarddgao/open-apply-jobs/data/**/*.parquet',
    hive_partitioning=1
  )
  WHERE date = '2026-04-17'
  GROUP BY source
""")
```

## License

- **Code:** [MIT](LICENSE)
- **Data:** Public job postings from public ATS APIs; the underlying listings belong to the companies that posted them. Redistributed as a convenience; use responsibly.
