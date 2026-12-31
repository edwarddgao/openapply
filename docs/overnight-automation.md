# Overnight application automation

OpenApply runs overnight as a macOS LaunchAgent. It does not use a hosted agent
automation and does not create remote tasks. The scheduled process launches the
existing external `claude -p` application agents directly, on Haiku 5.5.


The nightly run applies through Greenhouse, Lever, Ashby, Rippling, Gem, Workday, SmartRecruiters,
Workable, Oracle Recruiting (at most 10 a night), Eightfold (at most 10) and Meta (at most 2). Change the caps with
`--source-cap`. Amazon, Apple and Microsoft are not included: they need a login, and Chrome drops
those sites' logins from the profile copy the agents use.

## Nightly workflow

At 03:00 local time, `com.openapply.overnight`:

1. acquires a non-overlapping run lock;
2. validates disk space, applicant configuration, Chrome, the `claude` CLI, agent-browser,
   and Gmail IMAP access (a failure here only skips roles that need an emailed code);
3. refreshes all public ATS data locally;
4. converts the UTC day's snapshot to Parquet;
5. builds the candidate-specific shortlist locally;
6. selects only unhandled fresh roles using the application ledger;
7. applies four roles at a time (`--parallel`), each worker in its own profile-backed
   Chrome, until 08:00 (`--stop-at`; no new role after 07:45) or 500 roles; Workday goes last and fills
   whatever time is left; and
8. matches recruiter mail to the ledger (`applications/replies.jsonl`); and
9. writes one end-of-run summary.

Before the refresh it also saves a verified, compressed copy of the ledger to
`~/Library/Application Support/openapply/ledger-backups` (newest 30 kept). That is on the
same disk, so it covers mistakes, not a lost Mac.

## What a role agent can reach

Employer pages are untrusted, so each agent runs in a per-role folder under
`~/.openapply/roles` with Claude Code's Bash sandbox on: no network, Keychain, repository,
Chrome data or other home files. `agent-browser`, `scripts/gmail_imap.py` and
`scripts/compose_answer.py` in that folder are stand-ins that ask the launcher, which pins the
browser session, allows only form-filling commands, uploads only the resume, looks up only
this role's mail, and types the Workday password itself. The Chrome copy cannot open mail,
code hosting, banking and similar sites (`BLOCKED_BROWSER_HOSTS`). See
`scripts/agent_sandbox.py`. If a Claude Code update breaks it, roles fail rather than run
unsandboxed; `apply.py --no-sandbox-agents` is the manual way out. Codex agents
(`--agent codex`) are not sandboxed.

The application ledger prevents repeats. Anything ever submitted is never
retried, and current `blocked` or `needs_input` roles are skipped unless an
operator explicitly requests a retry.

## Requirements

- The Mac must be plugged in, online, logged into the desktop session, and awake
  when the job starts. The service runs under `caffeinate` after launch, so it
  stays awake while processing. A sleeping Mac runs a missed calendar job after
  waking, not during the night; keep an Amphetamine session active if overnight
  timing matters.
- Chrome's Default profile must remain signed in.
- Gmail needs an app password in the login keychain. Check it with
  `.venv/bin/python scripts/gmail_imap.py check`; the header of that script says how to add one.

- The repository virtualenv must exist at `.venv/`.

## Operations

Install or update the persistent schedule without starting a run immediately:

```bash
.venv/bin/python scripts/overnightctl.py install
```

Validate the complete refresh and shortlist path without submitting anything:

```bash
.venv/bin/python scripts/run_overnight.py --no-apply
```

Inspect the service and latest completed/failed summary:

```bash
.venv/bin/python scripts/overnightctl.py status
```

Pause future runs and safely stop a current run:

```bash
.venv/bin/python scripts/overnightctl.py stop
.venv/bin/python scripts/overnightctl.py pause
```

Resume the schedule:

```bash
.venv/bin/python scripts/overnightctl.py resume
```

Start immediately only when intentional—this can submit applications:

```bash
.venv/bin/python scripts/overnightctl.py start
```

Remove the schedule while preserving ledgers, summaries, and logs:

```bash
.venv/bin/python scripts/overnightctl.py uninstall
```

## Output and recovery

- Latest summary: `applications/overnight/latest-summary.json`
- Per-run summary: `applications/overnight/date=YYYY-MM-DD/run=*/summary.json`
- Per-run unresolved details: `applications/overnight/date=YYYY-MM-DD/run=*/unresolved.json`
- Per-run pipeline log: `applications/overnight/date=YYYY-MM-DD/run=*/pipeline.log`
- LaunchAgent output: `applications/overnight/launchd.out.log` and
  `applications/overnight/launchd.err.log`

If a run fails, the summary's `error` and failed stage identify whether the
problem was preflight, refresh, shortlist generation, or application execution.
After repairing the problem, use `overnightctl.py start`. The ledger makes the
restart idempotent: already handled roles are skipped.

The runner refuses to start when another pipeline holds its lock, another
`scripts/apply.py` process is active, fewer than 12 GiB are free, or configuration
JSON is invalid.

`data/` grows by about 0.4 GB a night. `scripts/prune_data.py` lists old snapshots that are
safely on Hugging Face, and deletes them with `--delete`.
