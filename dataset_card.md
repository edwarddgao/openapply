---
license: mit
language:
  - en
task_categories:
  - text-classification
  - text-retrieval
tags:
  - jobs
  - hiring
  - greenhouse
  - lever
  - ashby
  - rippling
  - gem
  - workday
  - smartrecruiters
  - workable
  - oracle
  - eightfold
  - successfactors
  - ats
size_categories:
  - 1M<n<10M
pretty_name: Open-Apply Jobs
configs:
  - config_name: default
    data_files:
      - split: train
        path: data/**/*.parquet
---

# Open-Apply Jobs

A daily-refreshed open dataset of active job postings sourced directly from public ATS APIs (Greenhouse, Lever, Ashby, Rippling, Gem, Workday, SmartRecruiters, Workable, Oracle Recruiting Cloud, Eightfold, SuccessFactors) and the career sites of Amazon, Meta, Apple, IBM, TikTok and ByteDance. Every record can be traced back to the hiring company's own career board.

- **Refresh:** automated daily at 06:00 UTC
- **Partitioning:** Hive-partitioned Parquet (`date=YYYY-MM-DD/source={ats}`)
- **Source code:** https://github.com/edwarddgao/openapply

## Usage

```python
from datasets import load_dataset
ds = load_dataset('edwarddgao/open-apply-jobs')
```

```python
# Latest snapshot only
import duckdb
duckdb.sql("""
  SELECT title, source_slug, apply_url, locations
  FROM read_parquet('hf://datasets/edwarddgao/open-apply-jobs/data/**/*.parquet',
                    hive_partitioning=1)
  WHERE date = (SELECT MAX(date) FROM read_parquet(
    'hf://datasets/edwarddgao/open-apply-jobs/data/**/*.parquet', hive_partitioning=1))
    AND 'Software Engineer' = ANY(string_split(title, ' '))
""").show()
```

## Partition layout

```
data/
├── date=YYYY-MM-DD/
│   ├── source=greenhouse/part-*.parquet
│   ├── source=lever/part-*.parquet
│   ├── source=ashby/part-*.parquet
│   └── source=…/part-*.parquet      # rippling, gem, workday, smartrecruiters, workable, oracle, eightfold, successfactors, amazon, ...
├── date=YYYY-MM-DD/
│   └── ...
```

Each `date=` folder is a full snapshot of active postings — not an incremental delta. Workday is the exception on freshness: its rate limit does not allow visiting every board daily, so boards not reached that day repeat their last good rows, at most 5 days old; a closed Workday job can linger that long. Diff two consecutive dates to get added / removed / modified jobs.

## Schema

| Field | Type | Notes |
|---|---|---|
| `id` | string | `{source}:{slug}:{native_id}` — unique across the dataset |
| `source` | string | `greenhouse` \| `lever` \| `ashby` \| `rippling` \| `gem` \| `workday` \| `smartrecruiters` \| `workable` \| `oracle` \| `eightfold` \| `successfactors` \| `amazon` \| `meta` \| `apple` \| `ibm` \| `tiktok` \| `bytedance` |
| `source_slug` | string | Tenant slug on that ATS (e.g. `databricks`, `spacex`) |
| `title` | string | Job title |
| `apply_url` | string | Canonical URL on the ATS career site |
| `description_html` | string? | Full HTML description. ~100% populated for Greenhouse/Lever/Ashby/Rippling/Gem/Workable; for Workday/SmartRecruiters/Oracle/Eightfold/SuccessFactors and the single-employer sources only on the day a job first appears (see below) |
| `employment_type` | string? | e.g. `FullTime`, `Contract`, `Internship` |
| `department` | string? | Free-form; ATS-dependent |
| `locations` | list[string] | Always a list; may be empty for fully-remote |
| `remote` | bool? | Structured where available; otherwise inferred from location text |
| `posted_at` | string? | Original publish/create timestamp where exposed (`first_published` for Greenhouse, `createdAt` for Lever, `publishedAt` for Ashby, `releasedDate` for SmartRecruiters, `published_on` (a date) for Workable). Workday: exact `startDate` on the day a job is first seen, else a date derived from "Posted N Days Ago" (null for "30+ Days Ago") |
| `updated_at` | string? | Last updated timestamp where exposed (currently Greenhouse; often absent from Lever/Ashby public APIs) |
| `salary_min` / `salary_max` | float? | Only Ashby/Lever expose structured comp (~30%). Greenhouse salary is embedded in `description_html` |
| `salary_currency` | string? | ISO 4217 (`USD`, `EUR`, `GBP`) |
| `salary_period` | string? | `HOUR` \| `DAY` \| `WEEK` \| `MONTH` \| `YEAR` |

## Collection methodology

1. **Tenant discovery.** Common Crawl CDX queries against each ATS's board hosts (`boards.greenhouse.io/*`, `jobs.lever.co/*`, `jobs.ashbyhq.com/*`, `*.myworkdayjobs.com/*`, …), unioned across five crawl snapshots, plus other public job indexes.
2. **Fetch.** Each tenant's public JSON board API is called with 16-way concurrency; retries only on transient 5xx/408/429/network errors.
3. **Normalize.** Per-ATS records are mapped to a canonical schema (the table above) — one adapter function per ATS.
4. **Publish.** Daily partition written via `pyarrow.parquet.write_to_dataset` with `zstd` compression, uploaded via `huggingface_hub.HfApi.upload_folder`.

No authentication required for any endpoint. Every URL hit is publicly documented or trivially discoverable in ATS client SDKs.

## What's covered / what isn't

**In scope:** Greenhouse, Lever, Ashby, Rippling and Gem (heavy on tech, startups, AI/ML, biotech and other knowledge-work employers), plus Workable (small and mid-size employers, many outside the US, plus staffing agencies), and Workday, SmartRecruiters and Oracle Recruiting Cloud (large enterprises, retail, healthcare, and many non-US employers). Those last three make up most rows by count; filter on `source` if you want the startup-heavy slice.

**Not in scope (yet):** iCIMS, SuccessFactors, Taleo, Jobvite.

## Known limitations

- **Some days are incomplete.** A source can fail or be throttled on a given day, so a job missing from one snapshot has not necessarily closed. Rippling is missing from 2026-12-18 on, and in late December 2026 most Workday tenants failed each day. Newer snapshots have per-source fetch counts in `stats/date=YYYY-MM-DD.json`; check them before reading a disappearance as a closed job.
- **Workday/SmartRecruiters/Oracle descriptions are incremental.** Their list APIs return no description, and fetching one per posting for ~1M postings a day is not feasible. Open postings are listed without it, and `description_html` (and Workday's `employment_type`, exact `posted_at`) is fetched only for postings from the last 2 days (Workday: since the board's last visit; Oracle: at most 500 per employer a day). To get a description, join on `id` to the earliest partition that has it.
- **Newer sources start mid-history.** Rippling, Gem, Workday, SmartRecruiters, Workable and Oracle rows appear only in partitions from the day they were added onward; earlier dates cover Greenhouse, Lever and Ashby only.
- **Workday lists at most 2,000 postings per career site.** The unfiltered list API stops there; the few larger sites are truncated. Oracle stops at 10,000 per employer, and Eightfold at the newest 3,000.
- **Employer-site sources.** Eightfold and SuccessFactors cover only the career sites found so far, not every customer. SuccessFactors, TikTok and ByteDance publish no posting date. Descriptions appear once, on the first day a job is seen; for Eightfold and Apple only the newest postings get the full text (other Apple rows carry a short summary every day). An employer can appear under two sources, for example its Eightfold site and its Workday board.
- **Oracle slugs are opaque.** `source_slug` is `{host}/{site}` with a coded host name (`fa-evmr-saasfaprod1…`), not the employer's name.
- **Timestamp migration.** Partitions published before the `updated_at` field was added used a best-effort `posted_at` field. For historical Greenhouse rows, `posted_at` may be the ATS `updated_at` value rather than the original `first_published` value. New partitions use the original publish/create timestamp for `posted_at` and store last-modified time separately in `updated_at` when exposed.
- **~30% tenant fetch failure rate.** Slugs in the input list include defunct/renamed companies CC still references. These return 404 and are dropped.
- **No tombstoning.** A job present in `date=N` but absent in `date=N+1` is simply gone; there's no explicit `closed_at` flag. Compute by diffing.
- **No deduplication across ATSes.** A company listing the same role on both Greenhouse and Lever will appear twice. Rare in practice.
- **Salary fields are sparse and noisy.** Where structured comp is exposed, regex-parsed from the ATS's free-form `compensationTierSummary` string. Fall back to `description_html` for the full picture.

## License

MIT for the dataset packaging. The underlying job descriptions are copyright their respective employers and are redistributed under fair use for research and product purposes. If you are an employer and want a listing removed, open an issue on the GitHub repo.

## Citation

```
@misc{openapply2026,
  author = {edwarddgao},
  title  = {Open-Apply Jobs},
  year   = {2026},
  url    = {https://huggingface.co/datasets/edwarddgao/open-apply-jobs}
}
```
