#!/usr/bin/env python3
"""Fetch Greenhouse security codes over IMAP with a non-expiring app password.

Replaces the `gws` OAuth path. The OAuth client for this project requests
restricted Gmail scopes against a consent screen that declares none, so Google
issues 7-day refresh tokens no matter the publishing status (already "In
production"). That cost two entire nights on 2026-08-25/26 and a re-login every
week before that. Gmail app passwords do not expire, so this ends the treadmill.

The password lives in the login keychain, never in the repo:

    security add-generic-password -s openapply-gmail-imap \\
        -a edwarddgao@gmail.com -w

(-w with no value prompts, so the secret never reaches a shell history or a log.)
"""

from __future__ import annotations

import argparse
import email
import imaplib
import json
import quopri
import re
import subprocess
import sys
import time
from email.header import decode_header, make_header
from email.message import Message
from html import unescape
from pathlib import Path
from typing import Any


REPO_ROOT = Path(__file__).resolve().parents[1]
KEYCHAIN_SERVICE = 'openapply-gmail-imap'
ENV_FALLBACK = 'OPENAPPLY_GMAIL_APP_PASSWORD'
IMAP_HOST = 'imap.gmail.com'
IMAP_PORT = 993
# Per-socket-operation limit. Without it a stalled connection blocks forever:
# the 2026-11-14 run sat in `check` for 2.5 days and no later night started.
IMAP_TIMEOUT_SECONDS = 60
# All Mail rather than INBOX: a filter or an archive sweep must not hide a code.
MAILBOX = '"[Gmail]/All Mail"'
GREENHOUSE_SENDERS = ('no-reply@us.greenhouse-mail.io', 'no-reply@eu.greenhouse-mail.io')
CODE_SUBJECT = 'Security code for your application'
# Greenhouse security codes are 8 mixed-case alphanumerics (N9NYu5Bu, UOrA7rR7,
# xQHmGBMT), filling fields #security-input-0..7. Case matters: an [A-Z0-9] pattern
# silently misses most real codes.
CODE_ANCHOR_RE = re.compile(
    r'security code field on your application:\s*([A-Za-z0-9]{8})\b', re.I
)
CODE_TOKEN_RE = re.compile(r'\b([A-Za-z0-9]{8})\b')

AUTH_EXIT = 2


class AuthError(RuntimeError):
    """Credentials are missing or rejected: every role in the batch will fail."""


def app_password(address: str) -> str:
    try:
        found = subprocess.run(
            ['/usr/bin/security', 'find-generic-password',
             '-s', KEYCHAIN_SERVICE, '-a', address, '-w'],
            capture_output=True, text=True, timeout=30,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise AuthError(f'keychain lookup failed: {exc}') from exc
    if found.returncode == 0 and found.stdout.strip():
        return found.stdout.strip()
    import os
    fallback = os.environ.get(ENV_FALLBACK, '').strip()
    if fallback:
        return fallback
    raise AuthError(
        f'no app password for {address}. Add one with: '
        f'security add-generic-password -s {KEYCHAIN_SERVICE} -a {address} -w'
    )


def profile_address() -> str:
    path = REPO_ROOT / 'config' / 'applicant-profile.json'
    with path.open(encoding='utf-8') as handle:
        profile = json.load(handle)
    for section in profile.values():
        if isinstance(section, dict) and section.get('email'):
            return str(section['email'])
    raise RuntimeError(f'no contact email in {path}')


def connect(address: str) -> imaplib.IMAP4_SSL:
    try:
        client = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT, timeout=IMAP_TIMEOUT_SECONDS)
    except OSError as exc:
        raise RuntimeError(f'cannot reach {IMAP_HOST}: {exc}') from exc
    try:
        client.login(address, app_password(address))
    except imaplib.IMAP4.error as exc:
        # Gmail answers a bad app password and a disabled-IMAP account the same way.
        raise AuthError(f'IMAP login rejected for {address}: {exc}') from exc
    return client


def decoded_text(part: Message) -> str:
    payload = part.get_payload(decode=True)
    if payload is None:
        return ''
    charset = part.get_content_charset() or 'utf-8'
    try:
        return payload.decode(charset, errors='replace')
    except LookupError:
        return payload.decode('utf-8', errors='replace')


def message_text(message: Message) -> str:
    """Plain text preferred; HTML stripped as a fallback so codes in styled mail land."""
    plain: list[str] = []
    html: list[str] = []
    for part in message.walk():
        if part.get_content_maintype() == 'multipart':
            continue
        if part.get_content_type() == 'text/plain':
            plain.append(decoded_text(part))
        elif part.get_content_type() == 'text/html':
            html.append(decoded_text(part))
    if plain:
        return '\n'.join(plain)
    markup = re.sub(r'(?is)<(style|script)\b.*?</\1>', ' ', '\n'.join(html))
    stripped = re.sub(r'<[^>]+>', ' ', markup)
    return unescape(quopri.decodestring(stripped.encode()).decode('utf-8', 'replace'))


def code_shaped(token: str) -> bool:
    """Reject ordinary 8-letter words without rejecting real codes.

    Greenhouse codes carry a digit or several capitals; English words in the mail
    body ("Greenhou", "resubmit") carry at most a single leading capital.
    """
    if any(char.isdigit() for char in token):
        return True
    return sum(1 for char in token if char.isupper()) >= 2


def extract_code(subject: str, body: str) -> tuple[str | None, str]:
    """Return (code, surrounding text) so the caller can eyeball the match."""
    text = subject + '\n' + body
    anchored = CODE_ANCHOR_RE.search(text)
    if anchored:
        start = max(0, anchored.start() - 40)
        return anchored.group(1), ' '.join(text[start:anchored.end() + 40].split())
    # The wording has been stable for 201 messages, but do not let a reworded
    # template turn into a silent "no code found" across a whole night.
    for line in text.splitlines():
        for candidate in CODE_TOKEN_RE.findall(line):
            if code_shaped(candidate):
                return candidate, ' '.join(line.split())[:200]
    return None, ''


def company_matches(subject: str, company: str) -> bool:
    """Loose subject match: 'Veterinary Emergency Group (VEG)' vs a shortlist slug.

    Compares on alphanumerics only, so punctuation, case, and spacing differences
    between the shortlist name and the mail subject do not cause a miss.
    """
    if not company:
        return True
    normalize = lambda value: re.sub(r'[^a-z0-9]+', '', value.lower())
    return normalize(company) in normalize(subject)


def search_codes(client: imaplib.IMAP4_SSL, company: str, within_minutes: int) -> list[dict[str, Any]]:
    """Search recent Greenhouse code mail, then filter by company locally.

    X-GM-RAW rejects a query containing double quotes ("BAD Could not parse
    command"), and company names carry parens and punctuation that break the
    grammar too ("Veterinary Emergency Group (VEG)"). So the server query stays
    quote-free and structural, and the company match happens here.
    """
    senders = ' OR '.join(f'from:{sender}' for sender in GREENHOUSE_SENDERS)
    days = max(1, (within_minutes + 1439) // 1440)
    query = f'({senders}) subject:({CODE_SUBJECT}) newer_than:{days}d'
    client.select(MAILBOX, readonly=True)
    status, data = client.search(None, 'X-GM-RAW', f'"{query}"')
    if status != 'OK' or not data or not data[0]:
        return []
    results: list[dict[str, Any]] = []
    cutoff = time.time() - within_minutes * 60
    for uid in data[0].split()[-25:]:
        status, fetched = client.fetch(uid, '(RFC822)')
        if status != 'OK' or not fetched or not isinstance(fetched[0], tuple):
            continue
        message = email.message_from_bytes(fetched[0][1])
        subject = str(make_header(decode_header(message.get('Subject', ''))))
        if not company_matches(subject, company):
            continue
        received = email.utils.parsedate_to_datetime(message.get('Date', ''))
        if received and received.timestamp() < cutoff:
            continue
        body = message_text(message)
        code, context = extract_code(subject, body)
        if code:
            results.append({
                'code': code,
                'subject': subject,
                'received': received.isoformat() if received else None,
                'context': context,
            })
    results.sort(key=lambda row: row['received'] or '', reverse=True)
    return results


def cmd_security_code(args: argparse.Namespace) -> int:
    address = args.address or profile_address()
    client = connect(address)
    try:
        deadline = time.time() + args.wait
        while True:
            matches = search_codes(client, args.company, args.within_minutes)
            if matches:
                print(json.dumps(matches[0], indent=2))
                return 0
            if time.time() >= deadline:
                break
            time.sleep(args.poll_interval)
    finally:
        try:
            client.logout()
        except (imaplib.IMAP4.error, OSError):
            pass
    print(json.dumps({
        'error': 'no security code found',
        'company': args.company,
        'waited_seconds': args.wait,
    }, indent=2))
    return 1


# Oracle Recruiting mail comes from each employer's own address, so match its wording:
# "BNY Careers - Confirm Your Identity", "Take action to confirm your identity".
# Eightfold sends every employer's code from one address: "Verify your email".
IDENTITY_QUERIES = {'oracle': 'subject:(confirm your identity)',
                    'eightfold': 'from:confirm@eightfold.ai subject:(verify your email)'}
IDENTITY_CODE_RE = re.compile(r'(?:pass\s?code|code)\b[^0-9]{0,80}\b(\d{6})\b', re.I)


def search_identity_codes(client: imaplib.IMAP4_SSL, ats: str, within_minutes: int) -> list[dict[str, Any]]:
    client.select(MAILBOX, readonly=True)
    status, data = client.search(None, 'X-GM-RAW', f'"{IDENTITY_QUERIES[ats]} newer_than:1d"')
    if status != 'OK' or not data or not data[0]:
        return []
    results = []
    for uid in data[0].split()[-10:]:
        status, fetched = client.fetch(uid, '(BODY.PEEK[])')
        if status != 'OK' or not fetched or not isinstance(fetched[0], tuple):
            continue
        message = email.message_from_bytes(fetched[0][1])
        received = email.utils.parsedate_to_datetime(message.get('Date', ''))
        if received.timestamp() < time.time() - within_minutes * 60:
            continue
        code = IDENTITY_CODE_RE.search(' '.join(message_text(message).split()))
        if code:
            results.append({
                'code': code.group(1),
                'from': str(make_header(decode_header(message.get('From', '')))),
                'subject': str(make_header(decode_header(message.get('Subject', '')))),
                'received': received.isoformat(),
            })
    return sorted(results, key=lambda row: row['received'], reverse=True)


def cmd_identity_code(args: argparse.Namespace) -> int:
    client = connect(args.address or profile_address())
    try:
        deadline = time.time() + args.wait
        while True:
            if matches := search_identity_codes(client, args.ats, args.within_minutes):
                print(json.dumps(matches[0], indent=2))
                return 0
            if time.time() >= deadline:
                break
            time.sleep(args.poll_interval)
    finally:
        try:
            client.logout()
        except (imaplib.IMAP4.error, OSError):
            pass
    print(json.dumps({'error': f'no {args.ats} identity code found', 'waited_seconds': args.wait}, indent=2))
    return 1


# Workday candidate-account mail: "Verify your candidate account" carries
# {tenant}.wdN.myworkdayjobs.com/{site}/activate/<token>/ and "Reset your password
# for your candidate account" carries .../passwordreset/<token>/. Senders vary by
# tenant (x@otp.workday.com, workday@bbva.com), so match on subject and link host.
# Some tenants (snapchat, ssctech) live on wdN.myworkdaysite.com/recruiting/{tenant}/
# instead; their reset mail arrived but went unmatched, blocking those roles.
WORKDAY_LINK_RE = re.compile(
    r'https://(?:([\w-]+)\.wd\d+\.myworkdayjobs\.com|wd\d+\.myworkdaysite\.com/recruiting/([\w-]+))'
    r'/[^\s"\'<>]*?/(activate|passwordreset)/[^\s"\'<>]+'
)

# Any one of these subjects is enough; the tenant in the link decides the company.
WORKDAY_SUBJECT_QUERY = ('(subject:(candidate account) OR subject:(verify your candidate account)'
                         ' OR subject:(reset your password))')


def search_workday_links(client: imaplib.IMAP4_SSL, tenant: str, kind: str,
                         within_minutes: int) -> list[dict[str, Any]]:
    days = max(1, (within_minutes + 1439) // 1440)
    client.select(MAILBOX, readonly=True)
    status, data = client.search(None, 'X-GM-RAW', f'"{WORKDAY_SUBJECT_QUERY} newer_than:{days}d"')
    if status != 'OK' or not data or not data[0]:
        return []
    results: list[dict[str, Any]] = []
    cutoff = time.time() - within_minutes * 60
    for uid in data[0].split()[-25:]:
        status, fetched = client.fetch(uid, '(RFC822)')
        if status != 'OK' or not fetched or not isinstance(fetched[0], tuple):
            continue
        message = email.message_from_bytes(fetched[0][1])
        received = email.utils.parsedate_to_datetime(message.get('Date', ''))
        if received and received.timestamp() < cutoff:
            continue
        for match in WORKDAY_LINK_RE.finditer(unescape(message_text(message))):
            if (match.group(1) or match.group(2)).lower() == tenant.lower() and match.group(3) == kind:
                results.append({
                    'link': match.group(0),
                    'kind': kind,
                    'received': received.isoformat() if received else None,
                })
                break
    results.sort(key=lambda row: row['received'] or '', reverse=True)
    return results


def cmd_workday_link(args: argparse.Namespace) -> int:
    address = args.address or profile_address()
    client = connect(address)
    try:
        deadline = time.time() + args.wait
        while True:
            matches = search_workday_links(client, args.tenant, args.kind, args.within_minutes)
            if matches:
                print(json.dumps(matches[0], indent=2))
                return 0
            if time.time() >= deadline:
                break
            time.sleep(args.poll_interval)
    finally:
        try:
            client.logout()
        except (imaplib.IMAP4.error, OSError):
            pass
    print(json.dumps({
        'error': f'no Workday {args.kind} link found',
        'tenant': args.tenant,
        'waited_seconds': args.wait,
    }, indent=2))
    return 1


def cmd_check(args: argparse.Namespace) -> int:
    address = args.address or profile_address()
    result: dict[str, Any] = {'address': address, 'available': False, 'error': None}
    try:
        client = connect(address)
        client.select(MAILBOX, readonly=True)
        client.logout()
        result['available'] = True
    except (AuthError, RuntimeError, imaplib.IMAP4.error, OSError) as exc:
        result['error'] = str(exc)
    print(json.dumps(result, indent=2))
    return 0 if result['available'] else AUTH_EXIT


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--address', default='', help='mailbox; default: applicant-profile email')
    sub = parser.add_subparsers(dest='command', required=True)

    check = sub.add_parser('check', help='verify IMAP credentials work')
    check.set_defaults(func=cmd_check)

    code = sub.add_parser('security-code', help='fetch a Greenhouse security code')
    code.add_argument('--company', default='', help='company name as it appears in the subject')
    code.add_argument('--wait', type=int, default=90, help='seconds to keep polling (default 90)')
    code.add_argument('--poll-interval', type=int, default=5)
    code.add_argument('--within-minutes', type=int, default=15,
                      help='ignore codes older than this (default 15)')
    code.set_defaults(func=cmd_security_code)

    for ats in IDENTITY_QUERIES:
        identity = sub.add_parser(f'{ats}-code', help=f'fetch the 6-digit code an {ats.title()} application emails')
        identity.add_argument('--wait', type=int, default=120, help='seconds to keep polling (default 120)')
        identity.add_argument('--poll-interval', type=int, default=5)
        identity.add_argument('--within-minutes', type=int, default=5,
                              help='ignore codes older than this (default 5)')
        identity.set_defaults(func=cmd_identity_code, ats=ats)

    link = sub.add_parser('workday-link', help='fetch a Workday account activation or password-reset link')
    link.add_argument('--tenant', required=True, help='Workday tenant, the first label of {tenant}.wdN.myworkdayjobs.com')
    link.add_argument('--kind', choices=('activate', 'passwordreset'), default='activate')
    link.add_argument('--wait', type=int, default=120, help='seconds to keep polling (default 120)')
    link.add_argument('--poll-interval', type=int, default=5)
    link.add_argument('--within-minutes', type=int, default=15,
                      help='ignore mail older than this (default 15)')
    link.set_defaults(func=cmd_workday_link)

    args = parser.parse_args()
    try:
        return args.func(args)
    except AuthError as exc:
        print(json.dumps({'error': str(exc), 'auth': False}, indent=2), file=sys.stderr)
        return AUTH_EXIT
    except RuntimeError as exc:
        print(json.dumps({'error': str(exc)}, indent=2), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
