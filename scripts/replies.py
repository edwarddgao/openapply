#!/usr/bin/env python3
"""Match recruiter mail to the application ledger and report which sources get replies.

    python scripts/replies.py --days 90          # update applications/replies.jsonl, print the report
    python scripts/replies.py --report-only      # report from what is already stored

Read-only on the mailbox, through the same IMAP app password as gmail_imap.py. Each
message is sorted by its subject; a subject that settles nothing ("Application update")
is decided from the first few KB of the body. Only sender, subject, date and the verdict
are stored, in a git-ignored file.

A reply is matched to the latest submitted application at that company before the mail
arrived, preferring one whose title appears in the subject. Rates are lower bounds:
mail that names no known company is listed as unmatched rather than guessed.
"""
from __future__ import annotations

import argparse
import collections
import email
import email.utils
import json
import re
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from email.header import decode_header, make_header
from pathlib import Path
from typing import Any, Iterable

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gmail_imap  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
LEDGER = REPO / 'applications' / 'status.jsonl'
STORE = REPO / 'applications' / 'replies.jsonl'
SUBJECT_WORDS = ('application', 'applying', 'applied', 'interview', 'candidacy', 'candidate', 'update', 'next',
                 'role', 'position', 'opportunity', 'assessment', 'schedule', 'availability', 'interest',
                 'screening', 'screen')

# Mail that looks like recruiting but is not a reply to an application.
NOISE_RE = re.compile(r'(?i)newsletter|leetcode|contest|job alert|jobs? (?:for you|matching)|paid interview|security code|'
                      r'verify your|reset your password|how was your|patient|unsubscribe|digest')
INTERVIEW_RE = re.compile(r'(?i)\binterview(?!\s+experience)|phone screen|\bprescreen|(?:your|request for|provide) .{0,20}availability|'
                          r'schedule (?:a|your|time)|(?:intro|introductory|quick) (?:call|chat)|call with')
ASSESSMENT_RE = re.compile(r'(?i)assessment|coding (?:challenge|test)|take[- ]home|complete (?:the |a |your )?(?:screening|questionnaire)|hackerrank|codesignal|coderbyte')
ACK_RE = re.compile(r'(?i)^(?:re: )?(?:thank(?:s| you)[\s,!-]+(?:\w+[\s,!-]+)?(?:for (?:your )?(?:applying|application|interest)|- we)|'
                    r'.*(?:application (?:was |has been )?(?:received|submitted|confirmation)|received your (?:\w+ )?application))')
REJECT_BODY_RE = re.compile(r'(?i)unfortunately|not (?:be )?(?:moving|move|proceed\w*|progress\w*) (?:forward|ahead|with your)|'
                            r'(?:decided|chosen|elected) (?:not )?to (?:move|proceed|pursue|go) (?:forward |ahead )?(?:with )?(?:other|another|different)|'
                            r'decided not to (?:move|proceed)|no longer (?:under consideration|being considered|considering)|not (?:been )?selected|'
                            r'(?:position|role) has been (?:filled|closed|cancel)|pursue other candidates|other candidates whose|'
                            r'regret to|will not be (?:advancing|continuing|moving)|unable to (?:move|offer|proceed)')
# Body wording counts only when it asks for a time now. "We would be happy to schedule a call
# if..." is boilerplate in plenty of acknowledgements.
INTERVIEW_BODY_RE = re.compile(r'(?i)calendly\.com|book (?:a|some) time|(?:share|send) (?:me |us )?your availability|'
                               r'invite you to (?:an? |the )?(?:\w+ )?interview')
ORDER = ('interview', 'assessment', 'rejected', 'acknowledged', 'other')
# Shared senders whose domain says nothing about the employer.
SHARED_DOMAINS = ('myworkday.com', 'workday.com', 'ashbyhq.com', 'greenhouse-mail.io', 'greenhouse.io', 'lever.co', 'workablemail.com',
                  'smartrecruiters.com', 'gem.com', 'rippling.com', 'gmail.com', 'google.com', 'modernhire.com',
                  'peopleanswers.com', 'coderbyte.com', 'hackerrank.com', 'codesignal.com', 'outlook.com', 'hey.com')
GENERIC_NAMES = {'careers', 'external', 'jobs', 'talent', 'the', 'group', 'data', 'software', 'engineer', 'team',
                 'remote', 'technology', 'health', 'global', 'update', 'research', 'interview', 'position',
                 'system', 'systems', 'engine', 'intelligence', 'mail', 'email', 'alerts', 'jobalerts',
                 'notifications', 'recruiting', 'recruitment', 'workday', 'greenhouse', 'lever', 'ashby',
                 'workable', 'rippling', 'smartrecruiters'}
# Where an employer's name may start inside a display name or subject.
NAME_START_RE = re.compile(r'(?i)(?:^|[:|\-\u2013\u2014@(]\s*|\b(?:to|at|with|from|for|joining|your|re|x)\s+)(?=\w)')


def squash(text: str) -> str:
    return re.sub(r'[^a-z0-9]+', '', text.lower())


def words(text: str) -> set[str]:
    return set(re.findall(r'[a-z0-9+#]{2,}', text.lower()))


def classify(subject: str, body: str = '') -> str:
    """interview | assessment | rejected | acknowledged | other. Empty body: subject only."""
    if NOISE_RE.search(subject):
        return 'other'
    # A rejection often keeps a warm subject ("Your interview with Acme"), so it wins on body text.
    if body and REJECT_BODY_RE.search(body):
        return 'rejected'
    if ASSESSMENT_RE.search(subject):
        return 'assessment'
    if INTERVIEW_RE.search(subject):
        return 'interview'
    if ACK_RE.search(subject):
        return 'acknowledged'
    if body and INTERVIEW_BODY_RE.search(body):
        return 'interview'
    return 'acknowledged' if body and re.search(r'(?i)received your application|thank you for (?:applying|your application)', body) else 'other'


def company_keys(slug: str) -> set[str]:
    """Names an employer may go by in mail: 'marmon/wd5/x' -> marmon; 'milwaukee-tool-1' -> milwaukeetool."""
    base = slug.split('/')[0].lower()
    keys = {squash(base), squash(re.sub(r'(?:[-_ ]?(?:inc|llc|ltd|corp|careers|jobs|hq|\d+))+$', '', base))}
    return {key for key in keys if len(key) >= 3 and key not in GENERIC_NAMES}


def mail_names(sender: str) -> set[str]:
    """Squashed names the sender itself gives: display name, mailbox at a shared host, domain."""
    name, address = email.utils.parseaddr(sender)
    local, _, domain = address.lower().partition('@')
    names = {squash(re.sub(r'(?i)\b(?:recruiting|hiring|talent|careers?|team|jobs?|from|via|hr|no-?reply|workday)\b', ' ', name))}
    if any(domain == shared or domain.endswith('.' + shared) for shared in SHARED_DOMAINS):
        names.add(squash(local))   # humana@myworkday.com
    else:
        names.update(squash(label) for label in domain.split('.')[:-1])
    return {key for key in names if len(key) >= 3 and key not in GENERIC_NAMES}


def phrases(text: str, longest: int = 5) -> set[str]:
    """Squashed runs of whole words that begin where a name can begin: 'at Milwaukee Tool'
    gives milwaukee, milwaukeetool. 'Cleveland Clinic Health System' never gives system."""
    found = set()
    for start in NAME_START_RE.finditer(text):
        parts = re.findall(r"[\w.&']+", text[start.end():])[:longest]
        found.update(squash(''.join(parts[:n])) for n in range(1, len(parts) + 1))
    return found


class Matcher:
    def __init__(self, submitted: Iterable[dict[str, Any]]):
        self.by_key: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
        for row in submitted:
            for key in company_keys(row.get('company_slug') or row['id'].split(':')[1]):
                self.by_key[key].append(row)

    def match(self, sender: str, subject: str, received: str) -> dict[str, Any] | None:
        keys = [key for key in mail_names(sender) if key in self.by_key]
        if not keys:  # short names ("box", "ford") only count when the sender itself uses them
            said = phrases(email.utils.parseaddr(sender)[0]) | phrases(subject)
            keys = [key for key in said if len(key) >= 5 and key in self.by_key]
        if not keys:
            return None
        best = max(keys, key=len)
        rows = [row for row in self.by_key[best] if row.get('updated_at', '') <= received]
        subject_words = words(subject)

        def fit(row: dict[str, Any]) -> tuple[float, str]:
            title = words(row.get('title', ''))
            return (len(title & subject_words) / len(title) if title else 0, row.get('updated_at', ''))

        return max(rows, key=fit) if rows else None


def submissions(ledger: Path) -> list[dict[str, Any]]:
    first: dict[str, dict[str, Any]] = {}
    with ledger.open(encoding='utf-8') as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if row.get('status') == 'submitted' and row.get('id'):
                first.setdefault(row['id'], row)
    return list(first.values())


def header(value: str | None) -> str:
    try:
        return ' '.join(str(make_header(decode_header(value or ''))).split())
    except (LookupError, UnicodeError, ValueError):
        return ' '.join((value or '').split())


def fetch_mail(days: int, known: set[str]) -> list[dict[str, Any]]:
    client = gmail_imap.connect(gmail_imap.profile_address())
    rows: list[dict[str, Any]] = []
    try:
        client.select(gmail_imap.MAILBOX, readonly=True)
        query = f'newer_than:{days}d -in:sent -in:chats (' + ' OR '.join(f'subject:{word}' for word in SUBJECT_WORDS) + ')'
        status, data = client.search(None, 'X-GM-RAW', f'"{query}"')
        ids = data[0].split() if status == 'OK' and data and data[0] else []
        for start in range(0, len(ids), 500):
            _, parts = client.fetch(b','.join(ids[start:start + 500]),
                                    '(BODY.PEEK[HEADER.FIELDS (FROM SUBJECT DATE MESSAGE-ID)])')
            for part in parts:
                if not isinstance(part, tuple):
                    continue
                message = email.message_from_bytes(part[1])
                key = (message.get('Message-ID') or '').strip()
                if not key or key in known:
                    continue
                try:
                    received = email.utils.parsedate_to_datetime(message.get('Date', '')).astimezone(timezone.utc)
                except (TypeError, ValueError):
                    continue
                rows.append({'message_id': key, 'uid': part[0].split()[0], 'from': header(message.get('From')),
                             'subject': header(message.get('Subject')),
                             'received': received.strftime('%Y-%m-%dT%H:%M:%SZ')})
        # Bodies only where the subject leaves it open; an acknowledgement subject can still
        # carry a rejection ("Thank you for your interest in Acme").
        unsure = [row for row in rows if not NOISE_RE.search(row['subject'])]
        by_uid = {row['uid']: row for row in unsure}
        for start in range(0, len(unsure), 200):
            _, parts = client.fetch(b','.join(row['uid'] for row in unsure[start:start + 200]), '(BODY.PEEK[]<0.12000>)')
            for part in parts:
                if isinstance(part, tuple) and part[0].split()[0] in by_uid:
                    text = gmail_imap.message_text(email.message_from_bytes(part[1]))
                    by_uid[part[0].split()[0]]['body'] = ' '.join(text.split())[:6000]
    finally:
        try:
            client.logout()
        except Exception:  # noqa: BLE001 - already have the data
            pass
    for row in rows:
        row['kind'] = classify(row['subject'], row.pop('body', ''))
        row.pop('uid')
    return rows


def load_store(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines() if line.strip()]


def save_store(path: Path, rows: list[dict[str, Any]]) -> None:
    with tempfile.NamedTemporaryFile('w', encoding='utf-8', dir=path.parent, delete=False) as handle:
        for row in sorted(rows, key=lambda row: row['received']):
            handle.write(json.dumps(row, sort_keys=True) + '\n')
    Path(handle.name).replace(path)


def report(submitted: list[dict[str, Any]], replies: list[dict[str, Any]], since: str) -> str:
    """Per-source reply counts for applications submitted since `since`, one best outcome per role."""
    window = {row['id']: row for row in submitted if row.get('updated_at', '') >= since}
    outcome: dict[str, str] = {}
    for reply in replies:
        role = reply.get('role_id')
        if role in window and reply['kind'] != 'other':
            outcome[role] = min(outcome.get(role, 'other'), reply['kind'], key=ORDER.index)

    def table(title: str, group: Any) -> list[str]:
        totals: collections.Counter = collections.Counter(group(row) for row in window.values())
        counts: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
        for role, kind in outcome.items():
            counts[group(window[role])][kind] += 1
        out = [f'{title:<18}{"submitted":>10}{"interview":>10}{"assess":>8}{"rejected":>9}{"ack":>7}{"per 1000":>10}']
        for name, total in totals.most_common(12):
            c = counts[name]
            out.append(f'{name:<18}{total:>10}{c["interview"]:>10}{c["assessment"]:>8}{c["rejected"]:>9}'
                       f'{c["acknowledged"]:>7}{1000 * c["interview"] / total:>10.1f}')
        return out + ['']

    lines = [f'Applications submitted since {since[:10]}: {len(window)}', '']
    lines += table('source', lambda row: row['id'].split(':', 1)[0])
    lines += table('month', lambda row: row.get('updated_at', '')[:7])
    lost = [r for r in replies if not r.get('role_id') and r['kind'] in ('interview', 'assessment') and r['received'] >= since]
    lines.append(f'Interview or assessment mail not matched to an application: {len(lost)}')
    lost = list({r['from']: r for r in lost}.values())   # newest per sender; reminders repeat
    lines += [f'  {r["received"][:10]}  {r["from"][:40]:<40}  {r["subject"][:80]}' for r in lost[-15:]]
    return '\n'.join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--days', type=int, default=90, help='how far back to read mail and report (default 90)')
    ap.add_argument('--ledger', type=Path, default=LEDGER)
    ap.add_argument('--store', type=Path, default=STORE)
    ap.add_argument('--report-only', action='store_true', help='do not connect to the mailbox')
    args = ap.parse_args()
    submitted = submissions(args.ledger)
    replies = load_store(args.store)
    if not args.report_only:
        replies += fetch_mail(args.days, {row['message_id'] for row in replies})
    matcher = Matcher(submitted)
    for reply in replies:  # re-matched every time, so matching fixes apply to old mail too
        role = matcher.match(reply['from'], reply['subject'], reply['received'])
        reply['role_id'] = role['id'] if role else None
    if not args.report_only:
        save_store(args.store, replies)
    since = (datetime.now(timezone.utc) - timedelta(days=args.days)).strftime('%Y-%m-%dT%H:%M:%SZ')
    print(report(submitted, replies, since))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
