#!/usr/bin/env python3
"""Open-Apply: ATS adapters → canonical JobPosting JSONL.

Usage:
  python3 oa_adapter.py --slug-dir slugs --out jobs.jsonl --limit 10
"""
import argparse, gzip, html, http.client, json, os, random, resource, sys, threading, time, urllib.request, urllib.error, urllib.parse, re
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, asdict
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta, timezone

UA = 'Mozilla/5.0 (open-apply/0.1)'
TIMEOUT = 20

@dataclass
class JobPosting:
    id: str                         # {source}:{slug}:{native_id}
    source: str                     # greenhouse|lever|ashby|rippling|gem|workday|smartrecruiters|workable|oracle|icims|eightfold|
                                    # successfactors|amazon|meta|apple|ibm|tiktok|bytedance
    source_slug: str                # tenant slug on the ATS
    title: str
    apply_url: str
    description_html: Optional[str] = None
    employment_type: Optional[str] = None
    department: Optional[str] = None
    locations: List[str] = field(default_factory=list)
    remote: Optional[bool] = None
    posted_at: Optional[str] = None    # original publish/create timestamp, ISO 8601
    updated_at: Optional[str] = None   # last updated timestamp, ISO 8601 when exposed
    salary_min: Optional[float] = None
    salary_max: Optional[float] = None
    salary_currency: Optional[str] = None
    salary_period: Optional[str] = None  # HOUR|DAY|WEEK|MONTH|YEAR

RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}
RATE_LIMIT_RETRIES = 4   # waits 5, 10, 20, 40s
PACED_RETRIES = 8        # ... then 40s each; a long listing should survive a run of stray 429s

class BudgetSpent(Exception):
    """A paced source ran out of its time budget before this request."""

class Pacer:
    """One request rate and time budget for every thread talking to a rate-limited source.

    A lone 429 only delays its own request. Once `limit` of the last WINDOW answers were
    429s, everyone pauses and the rate drops; successes raise it again slowly.
    """
    WINDOW = 20

    def __init__(self, rate: float = 4.0, low: float = 1.0, high: float = 5.0, pause: float = 30.0,
                 limit: int = 10):
        self.rate, self.low, self.high, self.pause = rate, low, high, pause
        self.limit = limit   # pause once this many of the last WINDOW answers were 429s
        self.lock = threading.Lock()
        self.next_at = self.paused_at = 0.0
        self.recent: deque = deque(maxlen=self.WINDOW)
        self.deadline: Optional[float] = None
        self.throttled = self.pauses = 0

    def start(self, minutes: float) -> None:
        self.deadline = time.monotonic() + minutes * 60 if minutes else None

    def stop(self) -> None:
        """The source refuses this address: send nothing more this run."""
        self.deadline = time.monotonic() - 1

    def wait(self) -> float:
        """Block until this thread may send; returns when that was. Turns are not reserved
        ahead, so a pause also holds back the threads already waiting."""
        while True:
            with self.lock:
                now = time.monotonic()
                if self.deadline and now > self.deadline:
                    raise BudgetSpent('time budget for this source is spent')
                if now >= self.next_at:
                    self.next_at = now + 1 / self.rate
                    return now
                left = self.next_at - now
            time.sleep(left)

    def succeeded(self) -> None:
        with self.lock:
            self.recent.append(0)
            self.rate = min(self.high, self.rate + 0.005)

    def throttle(self, sent_at: float) -> None:
        with self.lock:
            self.throttled += 1
            if sent_at < self.paused_at:   # sent before the last pause, so already answered for
                return
            self.recent.append(1)
            if sum(self.recent) < self.limit:
                return
            self.recent.clear(); self.pauses += 1
            self.rate = max(self.low, self.rate * 0.7)
            self.paused_at = time.monotonic()
            self.next_at = self.paused_at + self.pause

# Workday refuses most calls from GitHub's runners at any speed, so slowing down only loses
# boards: per minute, pausing at half refused reached 2, a steady 4/s reached 7, and 64
# unpaced workers had reached 20 (2026-12-27). So this keeps roughly that old volume as a
# ceiling and never pauses; each refused call still backs off on its own.
PACERS = {'workday': Pacer(rate=12, low=12, high=12, limit=Pacer.WINDOW + 1), 'eightfold': Pacer(rate=0.7, low=0.3, high=0.7), 'meta': Pacer(rate=3, high=3)}

def pacer_for(url: str) -> Optional[Pacer]:
    parts = urllib.parse.urlsplit(url)
    host = parts.hostname or ''
    if host.endswith('.myworkdayjobs.com'): return PACERS['workday']
    if host == 'www.metacareers.com': return PACERS['meta']
    # Eightfold customers use their own domains, so go by the API path.
    if parts.path.startswith(('/api/pcsx/', '/api/apply/v2/')): return PACERS['eightfold']
    return None

def _retry_wait(err: Exception, attempt: int, retries: int, paced: bool = False) -> Optional[float]:
    """Seconds to sleep before retrying after err, or None to give up."""
    if isinstance(err, urllib.error.HTTPError):
        if err.code not in RETRYABLE_STATUS: return None
        if err.code == 429:
            return min(5 * 2 ** attempt, 40) if attempt < (PACED_RETRIES if paced else RATE_LIMIT_RETRIES) else None
    return 1 + attempt if attempt < retries else None

def http_send(req: urllib.request.Request, timeout: int = TIMEOUT, retries: int = 2) -> bytes:
    attempt, pacer = 0, pacer_for(req.full_url)
    while True:
        turn = pacer.wait() if pacer else 0.0
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                body = r.read()
            if pacer: pacer.succeeded()
            return body
        except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.IncompleteRead) as e:
            if pacer and isinstance(e, urllib.error.HTTPError) and e.code == 429: pacer.throttle(turn)
            wait = _retry_wait(e, attempt, retries, paced=pacer is not None)
            if wait is None: raise
            if isinstance(e, urllib.error.HTTPError): e.close()
            time.sleep(wait); attempt += 1

def http_get(url: str, timeout: int = TIMEOUT, retries: int = 2, accept: str = 'application/json',
             gzipped: bool = False) -> bytes:
    headers = {'User-Agent': UA, 'Accept': accept, **({'Accept-Encoding': 'gzip'} if gzipped else {})}
    body = http_send(urllib.request.Request(url, headers=headers), timeout, retries)
    return gzip.decompress(body) if gzipped and body[:2] == b'\x1f\x8b' else body

def http_json(url: str, timeout: int = TIMEOUT) -> Any:
    return json.loads(http_get(url, timeout))

# ---------- Greenhouse ----------
def fetch_greenhouse(slug: str) -> List[JobPosting]:
    url = f'https://boards-api.greenhouse.io/v1/boards/{urllib.parse.quote(slug)}/jobs?content=true'
    d = http_json(url)
    out = []
    for j in d.get('jobs', []):
        loc_name = (j.get('location') or {}).get('name') or ''
        locs = [loc_name] if loc_name else []
        remote = ('remote' in loc_name.lower()) if loc_name else None
        out.append(JobPosting(
            id=f"greenhouse:{slug}:{j.get('id')}",
            source='greenhouse', source_slug=slug,
            title=j.get('title') or '',
            apply_url=j.get('absolute_url') or '',
            description_html=j.get('content'),
            department=next((d.get('name') for d in (j.get('departments') or []) if isinstance(d, dict)), None),
            locations=locs, remote=remote,
            posted_at=j.get('first_published') or j.get('updated_at'),
            updated_at=j.get('updated_at'),
        ))
    return out

# ---------- Lever ----------
def fetch_lever(slug: str) -> List[JobPosting]:
    url = f'https://api.lever.co/v0/postings/{urllib.parse.quote(slug)}?mode=json&limit=500'
    d = http_json(url)
    out = []
    if not isinstance(d, list): return out
    for j in d:
        cat = j.get('categories') or {}
        sal = j.get('salaryRange') or {}
        out.append(JobPosting(
            id=f"lever:{slug}:{j.get('id')}",
            source='lever', source_slug=slug,
            title=j.get('text') or '',
            apply_url=j.get('hostedUrl') or j.get('applyUrl') or '',
            description_html=j.get('descriptionPlain') or j.get('description'),
            employment_type=cat.get('commitment'),
            department=cat.get('team') or cat.get('department'),
            locations=[cat.get('location')] if cat.get('location') else [],
            remote=('remote' in (cat.get('location','').lower())) if cat.get('location') else None,
            posted_at=_epoch_to_iso(j.get('createdAt')),
            updated_at=_epoch_to_iso(j.get('updatedAt')),
            salary_min=sal.get('min'),
            salary_max=sal.get('max'),
            salary_currency=sal.get('currency'),
            salary_period=(sal.get('interval') or '').upper() or None,
        ))
    return out

def _epoch_to_iso(ms):
    if not ms: return None
    try:
        return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(ms/1000.0))
    except (TypeError, ValueError, OSError):
        return None

# ---------- Ashby ----------
def fetch_ashby(slug: str) -> List[JobPosting]:
    url = f'https://api.ashbyhq.com/posting-api/job-board/{urllib.parse.quote(slug)}?includeCompensation=true'
    d = http_json(url)
    out = []
    for j in d.get('jobs', []):
        sec_locs = [l.get('location') if isinstance(l, dict) else l for l in (j.get('secondaryLocations') or [])]
        comp = (j.get('compensation') or {}).get('compensationTierSummary') or ''
        sal_min = sal_max = sal_curr = None
        # Parse "$180K - $220K USD" style strings — best-effort
        m = re.search(r'([$£€])\s*(\d[\d,.kKmM]*)\s*(?:-|–|to)\s*([$£€]?)\s*(\d[\d,.kKmM]*)\s*([A-Z]{3})?', comp)
        if m:
            sal_min = _parse_num(m.group(2))
            sal_max = _parse_num(m.group(4))
            sal_curr = m.group(5) or {'$':'USD','£':'GBP','€':'EUR'}.get(m.group(1))
        out.append(JobPosting(
            id=f"ashby:{slug}:{j.get('id')}",
            source='ashby', source_slug=slug,
            title=j.get('title') or '',
            apply_url=j.get('jobUrl') or f'https://jobs.ashbyhq.com/{slug}/{j.get("id")}',
            description_html=j.get('descriptionHtml') or j.get('description'),
            employment_type=j.get('employmentType'),
            department=j.get('department') or j.get('team'),
            locations=[j.get('location')] + sec_locs if j.get('location') else sec_locs,
            remote=j.get('isRemote'),
            posted_at=j.get('publishedAt') or j.get('updatedAt'),
            updated_at=j.get('updatedAt'),
            salary_min=sal_min, salary_max=sal_max,
            salary_currency=sal_curr,
        ))
    return out

def _parse_num(s: str) -> Optional[float]:
    s = s.replace(',', '').strip().lower()
    mul = 1
    if s.endswith('k'): mul, s = 1_000, s[:-1]
    elif s.endswith('m'): mul, s = 1_000_000, s[:-1]
    try: return float(s) * mul
    except ValueError: return None

# ---------- Rippling ----------
# The board list omits description, dates and pay; each job needs a detail fetch.
def fetch_rippling(slug: str) -> List[JobPosting]:
    base = f'https://ats.rippling.com/api/v2/board/{urllib.parse.quote(slug)}/jobs'
    items, page = [], 0
    while True:
        d = http_json(f'{base}?pageSize=100&page={page}')
        items += d.get('items') or []
        page += 1
        if page >= (d.get('totalPages') or 0): break
    def detail(it):
        try:
            return it, http_json(f'{base}/{urllib.parse.quote(it["id"])}')
        except urllib.error.HTTPError:
            return it, {}

    out = []
    with ThreadPoolExecutor(4) as ex:
        details = list(ex.map(detail, items))
    for it, j in details:
        desc = j.get('description') or {}
        locs = [l.get('name') for l in (it.get('locations') or []) if l.get('name')]
        kinds = {l.get('workplaceType') for l in (it.get('locations') or [])}
        pay = next(iter(j.get('payRangeDetails') or []), {})
        out.append(JobPosting(
            id=f"rippling:{slug}:{it.get('id')}",
            source='rippling', source_slug=slug,
            title=it.get('name') or '',
            apply_url=it.get('url') or f'https://ats.rippling.com/{slug}/jobs/{it.get("id")}',
            description_html=''.join(filter(None, [desc.get('company'), desc.get('role')])) or None,
            employment_type=(j.get('employmentType') or {}).get('id'),
            department=(it.get('department') or {}).get('name'),
            locations=locs,
            remote=('REMOTE' in kinds) if kinds - {None} else None,
            posted_at=j.get('createdOn'),
            salary_min=pay.get('rangeStart'), salary_max=pay.get('rangeEnd'),
            salary_currency=pay.get('currency'), salary_period=pay.get('frequency'),
        ))
    return out

# ---------- Gem ----------
def fetch_gem(slug: str) -> List[JobPosting]:
    url = f'https://api.gem.com/job_board/v0/{urllib.parse.quote(slug)}/job_posts/'
    d = http_json(url)
    out = []
    if not isinstance(d, list): return out
    for j in d:
        offices = [((o.get('location') or {}).get('name')) for o in (j.get('offices') or [])]
        loc_name = (j.get('location') or {}).get('name')
        locs = list(dict.fromkeys(filter(None, [loc_name] + offices)))
        out.append(JobPosting(
            id=f"gem:{slug}:{j.get('id')}",
            source='gem', source_slug=slug,
            title=j.get('title') or '',
            apply_url=j.get('absolute_url') or f'https://jobs.gem.com/{slug}/{j.get("id")}',
            description_html=j.get('content'),
            employment_type=j.get('employment_type'),
            department=next((d.get('name') for d in (j.get('departments') or []) if isinstance(d, dict)), None),
            locations=locs,
            remote=(j.get('location_type') == 'remote') if j.get('location_type') else None,
            posted_at=j.get('first_published_at') or j.get('created_at'),
            updated_at=j.get('updated_at'),
        ))
    return out

# ---------- Workday ----------
# Slug is tenant/wdN/site. The list API only gives title, location and a relative
# "Posted N Days Ago", newest first, so page until postings age past WORKDAY_MAX_AGE and
# only fetch details (description, start date) for titles the shortlist would keep.
# With FULL_BOARDS (the published dataset) every listed posting is kept, and details
# are fetched only for postings from the last FULL_BOARDS_DETAIL_DAYS days, so each
# job gets its description once, in the daily partition where it first appears.
WORKDAY_MAX_AGE = 30
WORKDAY_MAX_PAGES = 50
WORKDAY_LIST_CAP = 2000   # the unfiltered list API repeats itself past offset 2000
FULL_BOARDS = False
FULL_BOARDS_DETAIL_DAYS = 2

def http_post_json(url: str, body: dict, timeout: int = TIMEOUT, retries: int = 2, headers: Optional[dict] = None) -> Any:
    return json.loads(http_send(urllib.request.Request(url, data=json.dumps(body).encode(), method='POST', headers={
        'User-Agent': UA, 'Accept': 'application/json', 'Content-Type': 'application/json', **(headers or {})}), timeout, retries))

def _workday_age_days(posted_on: str) -> Optional[int]:
    s = (posted_on or '').lower()
    if 'today' in s: return 0
    if 'yesterday' in s: return 1
    m = re.search(r'(\d+)\+?\s*days', s)
    return int(m.group(1)) + (1 if '+' in s else 0) if m else None

_role_re = None
def _workday_role_like(title: str) -> bool:
    global _role_re
    if _role_re is None:
        sys.path.insert(0, 'scripts')
        from build_shortlist import ROLE_RE
        _role_re = ROLE_RE
    return bool(_role_re.search(title))

def fetch_workday(slug: str) -> List[JobPosting]:
    tenant, dc, site = slug.split('/')
    host = f'https://{tenant}.{dc}.myworkdayjobs.com'
    base = f'{host}/wday/cxs/{tenant}/{site}'
    postings, total = [], None
    for page in range(WORKDAY_LIST_CAP // 20 if FULL_BOARDS else WORKDAY_MAX_PAGES):
        d = http_post_json(f'{base}/jobs', {'limit': 20, 'offset': page * 20, 'searchText': '', 'appliedFacets': {}})
        batch = d.get('jobPostings') or []
        postings += batch
        total = total or d.get('total')   # only reported on the first page
        ages = [_workday_age_days(p.get('postedOn')) for p in batch]
        if len(batch) < 20 or (total and len(postings) >= total):
            break
        if not FULL_BOARDS and ages and all(a is not None and a > WORKDAY_MAX_AGE for a in ages):
            break
    postings = [p for p in {p.get('externalPath'): p for p in postings}.values() if p.get('externalPath')]
    if FULL_BOARDS:
        # Reach back to the last visit, or jobs posted between two visits never get a description.
        window = max(FULL_BOARDS_DETAIL_DAYS, min(CARRY.days_since('workday', slug) or 0, CARRY_MAX_DAYS))
        wanted = [p for p in postings if (_workday_age_days(p.get('postedOn')) or 0) <= window]
    else:
        wanted = [p for p in postings if _workday_role_like(p.get('title') or '')
                  and (_workday_age_days(p.get('postedOn')) or 0) <= WORKDAY_MAX_AGE]

    def detail(p):
        try:
            return p, http_json(f'{base}{p["externalPath"]}').get('jobPostingInfo') or {}
        except urllib.error.HTTPError:
            return p, None
        except Exception:
            if not FULL_BOARDS: raise
            return p, {}   # keep the listed row without a description

    out = []
    with ThreadPoolExecutor(4) as ex:
        details = dict(ex.map(lambda p: (p['externalPath'], detail(p)[1]), wanted))
    today = datetime.now(timezone.utc).date()
    for p in postings:
        j = details.get(p['externalPath'], {} if FULL_BOARDS else None)
        if j is None or j.get('canApply') is False: continue
        if not j:
            age = _workday_age_days(p.get('postedOn'))
            posted = None if age is None or '+' in (p.get('postedOn') or '') else (today - timedelta(days=age)).isoformat()
            out.append(JobPosting(
                id=f"workday:{tenant}:{p['externalPath']}",
                source='workday', source_slug=slug,
                title=p.get('title') or '',
                apply_url=f'{host}/{site}{p["externalPath"]}',
                locations=[p['locationsText']] if p.get('locationsText') else [],
                remote=('remote' in p['locationsText'].lower() or None) if p.get('locationsText') else None,
                posted_at=posted,
            ))
            continue
        # Workday location labels are free text in either order ("Australia, WA,
        # Willowdale", "Hyderabad - Phoenix Equinox Tower 2") and misread as US
        # state codes / cities, so suffix the primary one with its real country.
        country = (j.get('country') or (j.get('jobRequisitionLocation') or {}).get('country') or {}).get('descriptor')
        primary = j.get('location') or p.get('locationsText')
        if primary and country and country.lower() not in primary.lower():
            primary = f'{primary}, {country}'
        locs = [l for l in [primary] + (j.get('additionalLocations') or []) if l]
        out.append(JobPosting(
            # Published rows key on externalPath so a job keeps one id whether or not
            # its details were fetched that day; local ids stay as the ledger has them.
            id=f"workday:{tenant}:{p['externalPath'] if FULL_BOARDS else j.get('id') or p['externalPath']}",
            source='workday', source_slug=slug,
            title=j.get('title') or p.get('title') or '',
            apply_url=j.get('externalUrl') or f'{host}/{site}{p["externalPath"]}',
            description_html=j.get('jobDescription'),
            employment_type=j.get('timeType'),
            locations=locs,
            remote=any('remote' in l.lower() for l in locs) or None,
            posted_at=j.get('startDate'),
        ))
    return out

# ---------- SmartRecruiters ----------
# The postings list has title, location and releasedDate but no description, so
# (as for Workday) only fetch details for recent, role-like titles, or with
# FULL_BOARDS keep every posting and fetch details for the newest ones.
SMARTRECRUITERS_MAX_AGE = 30

def fetch_smartrecruiters(slug: str) -> List[JobPosting]:
    base = f'https://api.smartrecruiters.com/v1/companies/{urllib.parse.quote(slug)}/postings'
    cutoff = time.time() - (FULL_BOARDS_DETAIL_DAYS if FULL_BOARDS else SMARTRECRUITERS_MAX_AGE) * 86400
    postings, offset = [], 0
    while True:
        d = http_json(f'{base}?limit=100&offset={offset}')
        batch = d.get('content') or []
        postings += batch
        offset += len(batch)
        if not batch or offset >= (d.get('totalFound') or 0): break

    def recent(p):
        try:
            return datetime.fromisoformat((p.get('releasedDate') or '').replace('Z', '+00:00')).timestamp() >= cutoff
        except (KeyError, TypeError, ValueError):
            return True

    if FULL_BOARDS:
        wanted = [p for p in postings if recent(p)]
    else:
        wanted = [p for p in postings if recent(p) and _workday_role_like(
            f"{p.get('name') or ''} {(p.get('department') or {}).get('label') or ''}")]

    def detail(p):
        try:
            return p, http_json(f'{base}/{urllib.parse.quote(str(p["id"]))}')
        except urllib.error.HTTPError:
            return p, None
        except Exception:
            if not FULL_BOARDS: raise
            return p, {}

    out = []
    with ThreadPoolExecutor(4) as ex:
        details = dict((p['id'], j) for p, j in ex.map(detail, wanted))
    for p in postings if FULL_BOARDS else wanted:
        j = details.get(p['id'], {})
        if j is None or j.get('active') is False: continue
        loc = j.get('location') or p.get('location') or {}
        place = loc.get('fullLocation') or ', '.join(filter(None, [loc.get('city'), loc.get('region'), (loc.get('country') or '').upper()]))
        sections = ((j.get('jobAd') or {}).get('sections') or {})
        out.append(JobPosting(
            id=f"smartrecruiters:{slug}:{p.get('id')}",
            source='smartrecruiters', source_slug=slug,
            title=p.get('name') or '',
            apply_url=j.get('postingUrl') or f'https://jobs.smartrecruiters.com/{slug}/{p.get("id")}',
            description_html=''.join((sections.get(k) or {}).get('text') or '' for k in
                                     ('jobDescription', 'qualifications', 'additionalInformation')) or None,
            employment_type=(p.get('typeOfEmployment') or {}).get('label'),
            department=(p.get('department') or {}).get('label'),
            locations=[place] if place else [],
            remote=loc.get('remote'),
            posted_at=p.get('releasedDate'),
        ))
    return out

# ---------- Workable ----------
# Workable's job-board syndication feed lists every published job across all its
# customers (~170k, ~840 MB) in one download. The per-board widget API took 11h
# for 6.7k boards and got this IP a 13.5h Cloudflare ban on all of
# apply.workable.com (2026-09-26), so never fan out over boards. The feed has no
# board slug, so the company name is slugified instead.
WORKABLE_FEED_URL = 'https://www.workable.com/boards/workable.xml'
WORKABLE_FEED_SLUG = 'feed'

def _country_name(code: str) -> str:
    # The feed gives ISO codes, and many collide with US state codes the shortlist
    # reads as domestic (CO Colombia/Colorado, ID Indonesia/Idaho, AR, DE, IN, PA).
    import pycountry
    country = pycountry.countries.get(alpha_2=code.upper()) if len(code) == 2 else None
    if country is None:
        return code
    return {'US': 'United States', 'CA': 'Canada'}.get(country.alpha_2) or getattr(country, 'common_name', None) or country.name

def _slugify(name: str) -> str:
    return re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-') or 'unknown'

def fetch_workable(slug: str = WORKABLE_FEED_SLUG) -> List[JobPosting]:
    import xml.etree.ElementTree as ET
    from email.utils import parsedate_to_datetime
    out: Dict[str, JobPosting] = {}
    # Since 2026-11-23 the feed returns 403 "compressed download required" unless
    # the client asks for gzip.
    req = urllib.request.Request(WORKABLE_FEED_URL, headers={'User-Agent': 'openapply/1.0',
                                                              'Accept-Encoding': 'gzip'})
    with urllib.request.urlopen(req, timeout=300) as resp:
        gzipped = 'gzip' in (resp.headers.get('Content-Encoding') or '').lower()
        stream = gzip.GzipFile(fileobj=resp) if gzipped else resp
        for _, el in ET.iterparse(stream):
            if el.tag != 'job':
                continue
            d = {c.tag: (c.text or '').strip() for c in el}
            el.clear()
            try:
                posted = parsedate_to_datetime(d.get('date', '')).isoformat().replace('+00:00', 'Z')
            except (TypeError, ValueError):
                posted = None
            company = d.get('company', '')
            place = ', '.join(filter(None, [d.get('city'), d.get('state'), _country_name(d.get('country', ''))]))
            job_id = f"workable:{_slugify(company)}:{d.get('referencenumber')}"
            if job_id in out:  # the feed repeats a job once per location
                if place and place not in out[job_id].locations:
                    out[job_id].locations.append(place)
                continue
            out[job_id] = JobPosting(
                id=job_id,
                source='workable', source_slug=_slugify(company),
                title=d.get('title', ''),
                apply_url=d.get('url') or f"https://apply.workable.com/j/{d.get('referencenumber')}",
                description_html=d.get('description') or None,
                employment_type=d.get('jobtype') or None,
                department=d.get('category') or None,
                locations=[place] if place else [],
                remote={'true': True, 'false': False}.get(d.get('remote', '').lower()),
                posted_at=posted,
            )
    return list(out.values())

# ---------- Oracle Recruiting Cloud ----------
# Slug is host/site. The API ignores a site number it does not know and then returns the
# whole host: exactly the union of its career sites (checked on 8 hosts, 2026-12-27). So
# one listing per host covers every site without duplicates; the slug's site is only used
# for links. Details (description, start time) follow the FULL_BOARDS_DETAIL_DAYS rule.
ORACLE_ALL_SITES = 'ALL_SITES'
ORACLE_PAGE = 200
ORACLE_LIST_CAP = 10000   # offsets from 10000 on come back empty
# Some employers re-date every posting daily (one retailer: 91k), so "recent" needs a bound.
ORACLE_DETAIL_CAP = 500
ORACLE_MAX_AGE = 30

def fetch_oracle(slug: str) -> List[JobPosting]:
    host, site = slug.split('/')
    api = f'https://{host}/hcmRestApi/resources/latest'
    postings: Dict[str, dict] = {}
    for offset in range(0, ORACLE_LIST_CAP, ORACLE_PAGE):
        d = http_json(f'{api}/recruitingCEJobRequisitions?onlyData=true&expand=requisitionList.secondaryLocations'
                      f'&finder=findReqs;siteNumber={ORACLE_ALL_SITES},limit={ORACLE_PAGE},offset={offset},'
                      f'sortBy=POSTING_DATES_DESC', timeout=40)
        page = (d.get('items') or [{}])[0]
        postings.update((str(p['Id']), p) for p in page.get('requisitionList') or [] if p.get('Id'))
        if offset + ORACLE_PAGE >= (page.get('TotalJobsCount') or 0): break

    if not FULL_BOARDS:   # the shortlist judges roles by their description, so read each candidate's
        postings = {i: p for i, p in postings.items() if _workday_role_like(p.get('Title') or '')}
    today = datetime.now(timezone.utc).date()
    recent = (today - timedelta(days=FULL_BOARDS_DETAIL_DAYS if FULL_BOARDS else ORACLE_MAX_AGE)).isoformat()
    wanted = [i for i, p in postings.items() if (p.get('PostedDate') or '') >= recent][:ORACLE_DETAIL_CAP]
    if not FULL_BOARDS: postings = {i: postings[i] for i in wanted}

    def detail(job_id):
        try:
            d = http_json(f'{api}/recruitingCEJobRequisitionDetails?onlyData=true&expand=all'
                          f'&finder=ById;Id=%22{urllib.parse.quote(job_id)}%22,siteNumber={site}')
            return (d.get('items') or [{}])[0]
        except (OSError, ValueError):
            return {}   # keep the listed row without a description

    with ThreadPoolExecutor(4) as ex:
        details = dict(zip(wanted, ex.map(detail, wanted)))
    out = []
    for job_id, p in postings.items():
        j = details.get(job_id, {})
        places = [p.get('PrimaryLocation')] + [l.get('Name') for l in p.get('secondaryLocations') or []]
        kind = p.get('WorkplaceTypeCode')
        out.append(JobPosting(
            id=f'oracle:{host}:{job_id}',
            source='oracle', source_slug=slug,
            title=p.get('Title') or '',
            apply_url=f'https://{host}/hcmUI/CandidateExperience/en/sites/{site}/job/{urllib.parse.quote(job_id)}',
            description_html=''.join(j.get(k) or '' for k in (
                'ExternalDescriptionStr', 'ExternalResponsibilitiesStr', 'ExternalQualificationsStr')) or None,
            employment_type=j.get('JobSchedule') or p.get('JobSchedule'),
            department=j.get('Category') or p.get('JobFamily'),
            locations=list(dict.fromkeys(l for l in places if l)),
            remote=(kind == 'ORA_REMOTE') if kind else None,
            posted_at=j.get('ExternalPostedStartDate') or p.get('PostedDate'),
        ))
    return out

# ---------- iCIMS ----------
# No JSON API: job cards come from the HTML search page, and each job page embeds a
# schema.org JobPosting. The list has no dates, so only the newest jobs (highest ids) get
# a detail fetch; the rest are listed without a description or posting date.
# Written from Common Crawl copies because every *.icims.com career host was failing DNS
# on 2026-12-27; run it against live portals before adding it to DEFAULT_ATS.
ICIMS_DETAIL_CAP = 10
ICIMS_MAX_PAGES = 200
_ICIMS_CARD_RE = re.compile(r'<li class="iCIMS_JobCardItem">(.*?)</li>\s*(?=<li class="iCIMS_JobCardItem">|</ul>)', re.S)
_ICIMS_LINK_RE = re.compile(r'<a href="([^"?]*/jobs/(\d+)/[^"?]*/job)[^"]*"[^>]*>(.*?)</a>', re.S)
_ICIMS_FIELD_RE = re.compile(r'<dt[^>]*>(.*?)</dt>\s*<dd[^>]*>(.*?)</dd>', re.S)
_ICIMS_LEFT_RE = re.compile(r'<div class="col-xs-6 header left">(.*?)</div>', re.S)
_LD_JSON_RE = re.compile(r'<script[^>]*application/ld\+json[^>]*>(.*?)</script>', re.S)

def _text(fragment: str) -> str:
    return ' '.join(html.unescape(re.sub(r'<[^>]+>', ' ', fragment)).split())

def parse_icims_list(page: str) -> tuple:
    """([{id, url, title, fields}], number of result pages)"""
    jobs = []
    for card in _ICIMS_CARD_RE.findall(page):
        link = _ICIMS_LINK_RE.search(card)
        if not link: continue
        heading = re.search(r'<h[1-6][^>]*>(.*?)</h[1-6]>', link.group(3), re.S)
        fields = {}
        for block in _ICIMS_LEFT_RE.findall(card):
            label = re.search(r'field-label">(.*?)</span>(.*)', block, re.S)
            if label: fields[_text(label.group(1)).lower()] = _text(label.group(2))
        for name, value in _ICIMS_FIELD_RE.findall(card):
            fields[_text(name).lower()] = _text(value)
        jobs.append({'id': link.group(2), 'url': link.group(1), 'fields': fields,
                     'title': _text(heading.group(1) if heading else link.group(3))})
    pages = re.search(r'Page\s+\d+\s+of\s+(\d+)', page)
    return jobs, int(pages.group(1)) if pages else 1

def parse_job_ld(page: str) -> dict:
    for block in _LD_JSON_RE.findall(page):
        try: d = json.loads(block)
        except ValueError: continue
        if isinstance(d, dict) and d.get('@type') == 'JobPosting': return d
    return {}

def _icims_place(place: dict) -> str:
    address = place.get('address') or {}
    parts = [address.get(k) for k in ('addressLocality', 'addressRegion', 'addressCountry')]
    return ', '.join(p.strip(' ,') for p in parts if p and p != 'UNAVAILABLE')

def fetch_icims(slug: str) -> List[JobPosting]:
    base = f'https://{slug}.icims.com/jobs'
    found: Dict[str, dict] = {}
    for n in range(ICIMS_MAX_PAGES):
        page = http_get(f'{base}/search?ss=1&in_iframe=1&pr={n}', accept='text/html').decode('utf-8', 'replace')
        jobs, pages = parse_icims_list(page)
        new = [j for j in jobs if j['id'] not in found]
        found.update((j['id'], j) for j in new)
        if not new or n + 1 >= pages: break

    def detail(j):
        try:
            return parse_job_ld(http_get(f"{j['url']}?in_iframe=1", accept='text/html').decode('utf-8', 'replace'))
        except OSError:
            return {}
    newest = sorted(found.values(), key=lambda j: -int(j['id']))[:ICIMS_DETAIL_CAP]
    details = {j['id']: detail(j) for j in newest}
    out = []
    for job_id, j in found.items():
        d, f = details.get(job_id, {}), j['fields']
        places = d.get('jobLocation') or []
        locs = [p for p in map(_icims_place, places if isinstance(places, list) else [places]) if p]
        # A card shows only the first of several locations, so the job page wins.
        if not locs:
            locs = next(([v] for k, v in f.items() if v and ('location' in k or k == 'city')), [])
        kind = d.get('employmentType')
        out.append(JobPosting(
            id=f'icims:{slug}:{job_id}',
            source='icims', source_slug=slug,
            title=d.get('title') or j['title'],
            apply_url=j['url'],
            description_html=d.get('description'),
            employment_type=kind if isinstance(kind, str) and kind != 'OTHER' else f.get('type') or f.get('position type'),
            department=f.get('department') or f.get('category') or d.get('occupationalCategory'),
            locations=locs,
            remote=(any('remote' in l.lower() for l in locs) or 'remote' in f.get('remote', '').lower()) if locs else None,
            posted_at=d.get('datePosted'),
        ))
    return out

# ---------- Eightfold ----------
# Slug is host/domain, where domain is the employer id the API wants (from the site's own
# sitemap). Newer career sites answer on pcsx; the others say "PCSX is not enabled" with a
# 403 and use the older v2 endpoint. Both give 10 jobs a page whatever is asked for.
EIGHTFOLD_PAGE = 10
EIGHTFOLD_DETAIL_CAP = 100
EIGHTFOLD_MAX_AGE = 30
# CloudFront blocks an address across every employer after roughly 500 requests in 7 minutes
# (2026-12-27), hence the slow Pacer, and the cap on the few employers with more jobs.
EIGHTFOLD_LIST_CAP = 3000

def fetch_eightfold(slug: str) -> List[JobPosting]:
    host, domain = slug.split('/')
    def ask(path: str) -> dict:
        try:
            return http_json(f'https://{host}/api/{path}')
        except urllib.error.HTTPError as e:
            # Eightfold's own refusals are JSON; an HTML one is the block, and asking on prolongs it.
            if e.code == 403 and not e.read(200).lstrip().startswith(b'{'):
                PACERS['eightfold'].stop()
                raise BudgetSpent('eightfold is blocking this address') from e
            raise
    def listing(api: str, start: int) -> dict:
        d = ask(f'{api}?domain={domain}&query=&location=&start={start}&sort_by=timestamp')
        return d.get('data') or d
    api = 'pcsx/search'
    try:
        page = listing(api, 0)
    except urllib.error.HTTPError as e:
        if e.code != 403: raise
        api = 'apply/v2/jobs'
        page = listing(api, 0)
    posted = lambda p: p.get('postedTs') or p.get('t_create') or 0
    oldest = time.time() - (FULL_BOARDS_DETAIL_DAYS if FULL_BOARDS else EIGHTFOLD_MAX_AGE) * 86400
    postings: Dict[str, dict] = {}
    start = 0
    while page.get('positions'):
        postings.update((str(p['id']), p) for p in page['positions'])
        start += len(page['positions'])
        if start >= min(page.get('count') or 0, EIGHTFOLD_LIST_CAP): break
        if not FULL_BOARDS and all(posted(p) < oldest for p in page['positions']): break   # newest first
        page = listing(api, start)

    if not FULL_BOARDS:   # the shortlist judges roles by their description, so read each candidate's
        postings = {i: p for i, p in postings.items() if posted(p) >= oldest and _workday_role_like(p.get('name') or '')}
    wanted = [i for i, p in postings.items() if posted(p) >= oldest][:EIGHTFOLD_DETAIL_CAP]
    if not FULL_BOARDS: postings = {i: postings[i] for i in wanted}
    def detail(job_id: str) -> Optional[str]:
        try:
            if api == 'pcsx/search':
                d = ask(f'pcsx/position_details?position_id={job_id}&domain={domain}&hl=en')
                return (d.get('data') or {}).get('jobDescription')
            return ask(f'apply/v2/jobs/{job_id}?domain={domain}').get('job_description')
        except (OSError, ValueError, BudgetSpent):
            return None   # keep the listed row without a description
    with ThreadPoolExecutor(2) as ex:
        details = dict(zip(wanted, ex.map(detail, wanted)))
    out = []
    for job_id, p in postings.items():
        option = p.get('workLocationOption') or p.get('work_location_option')
        out.append(JobPosting(
            id=f'eightfold:{host}:{job_id}',
            source='eightfold', source_slug=slug,
            title=p.get('name') or '',
            apply_url=p.get('canonicalPositionUrl') or f'https://{host}/careers/job/{job_id}',
            description_html=details.get(job_id) or None,
            department=p.get('department'),
            locations=[l for l in p.get('locations') or [p.get('location')] if l],
            remote=(option.startswith('remote')) if option else None,
            posted_at=_epoch_to_iso(posted(p) * 1000),
            updated_at=_epoch_to_iso((p.get('t_update') or 0) * 1000),
        ))
    return out

# ---------- SuccessFactors ----------
# Slug is the career site's host. Each site publishes a Google-jobs RSS feed with every
# open job and its full description, but no posting date.
_XML_ILLEGAL_RE = re.compile(rb'[\x00-\x08\x0b\x0c\x0e-\x1f]')

def fetch_successfactors(slug: str) -> List[JobPosting]:
    import xml.etree.ElementTree as ET
    body = http_get(f'https://{slug}/googlefeed.xml', timeout=180, accept='*/*', gzipped=True)
    root = ET.fromstring(_XML_ILLEGAL_RE.sub(b'', body))
    out: Dict[str, JobPosting] = {}
    for item in root.iter('item'):
        d = {c.tag.rsplit('}', 1)[-1]: (c.text or '').strip() for c in item}
        place, job_id = d.get('location') or '', d.get('id') or d.get('guid')
        if not job_id: continue
        if job_id in out:
            if place and place not in out[job_id].locations: out[job_id].locations.append(place)
            continue
        out[job_id] = JobPosting(
            id=f'successfactors:{slug}:{job_id}',
            source='successfactors', source_slug=slug,
            title=(d.get('title') or '').removesuffix(f'({place})').strip(),
            apply_url=d.get('link') or f'https://{slug}/job/{job_id}/',
            description_html=html.unescape(d.get('description') or '') or None,
            department=d.get('job_function') or None,
            locations=[place] if place else [],
            remote=('remote' in place.lower() or None) if place else None,
        )
    return list(out.values())

# ---------- Amazon ----------
# The search returns at most 10,000 jobs per query, so it is asked per country, and per
# category within a country that is still too large (the US).
AMAZON_CAP = 10000

def fetch_amazon(slug: str = 'amazon') -> List[JobPosting]:
    def search(filters: list, offset: int = 0, facet: str = '') -> dict:
        params = [('result_limit', 100), ('offset', offset), ('sort', 'recent'), *filters]
        if facet: params.append(('facets[]', facet))
        d = http_json('https://www.amazon.jobs/en/search.json?' + urllib.parse.urlencode(params), timeout=60)
        if d.get('error'): raise ValueError(f"amazon search: {d['error']}")
        return d
    def values(facet: str, filters: list) -> list:
        rows = search(filters, facet=facet)['facets'].get(f'{facet}_facet') or []
        return [pair for row in rows for pair in row.items()]
    queries = []
    for country, count in values('normalized_country_code', []):
        by_country = [('normalized_country_code[]', country)]
        if count < AMAZON_CAP: queries.append((by_country, count)); continue
        queries += [([*by_country, ('category[]', c)], n) for c, n in values('category', by_country)]
    pages = [(f, offset) for f, n in queries for offset in range(0, min(n, AMAZON_CAP), 100)]
    with ThreadPoolExecutor(4) as ex:
        found = [j for d in ex.map(lambda q: search(*q), pages) for j in d.get('jobs') or []]
    out: Dict[str, JobPosting] = {}
    for j in found:
        places = []
        for raw in j.get('locations') or []:
            try: places.append(json.loads(raw).get('normalizedLocation'))
            except (ValueError, AttributeError): pass
        places = list(dict.fromkeys(p for p in places if p)) or [j.get('normalized_location') or j.get('location')]
        sections = (('', 'description'), ('Basic Qualifications', 'basic_qualifications'),
                    ('Preferred Qualifications', 'preferred_qualifications'))
        try: posted = datetime.strptime(j.get('posted_date') or '', '%B %d, %Y').date().isoformat()
        except ValueError: posted = None
        out[j['id_icims']] = JobPosting(
            id=f"amazon:amazon:{j['id_icims']}",
            source='amazon', source_slug='amazon',
            title=j.get('title') or '',
            apply_url=f"https://www.amazon.jobs{j.get('job_path')}",
            description_html=''.join((f'<h2>{h}</h2>' if h else '') + j[k] for h, k in sections if j.get(k)) or None,
            employment_type=j.get('job_schedule_type'),
            department=j.get('job_category'),
            locations=[p for p in places if p],
            remote=any('virtual' in (p or '').lower() or 'remote' in (p or '').lower() for p in places) or None,
            posted_at=posted,
        )
    return list(out.values())

# ---------- Meta ----------
# The sitemap lists every job but only its URL (and stamps them all with today's date), so
# each job page is read once and its row reused from the carry-over file after that.
def fetch_meta(slug: str = 'meta') -> List[JobPosting]:
    sitemap = http_get('https://www.metacareers.com/jobsearch/sitemap.xml', accept='*/*').decode()
    urls = {m.group(2): m.group(1) for m in re.finditer(r'<loc>(https://[^<]*/job_details/(\d+)/?)</loc>', sitemap)}
    known = {row['id'].rsplit(':', 1)[-1]: row for row in CARRY.rows('meta', slug) or []}
    def read(job_id: str) -> Optional[JobPosting]:
        if job_id in known: return JobPosting(**known[job_id])
        try:
            page = http_get(urls[job_id], accept='text/html', gzipped=True).decode('utf-8', 'replace')
        except (OSError, http.client.IncompleteRead, BudgetSpent):
            return None
        d = parse_job_ld(page)
        if not d: return None
        places = d.get('jobLocation') or []
        places = [p.get('name') for p in (places if isinstance(places, list) else [places]) if p.get('name')]
        sections = (('', 'description'), ('Responsibilities', 'responsibilities'), ('Qualifications', 'qualifications'))
        return JobPosting(
            id=f'meta:meta:{job_id}', source='meta', source_slug=slug,
            title=d.get('title') or '', apply_url=urls[job_id],
            description_html=''.join((f'<h2>{h}</h2>' if h else '') + str(d[k]) for h, k in sections if d.get(k)) or None,
            employment_type=d.get('employmentType') if isinstance(d.get('employmentType'), str) else None,
            locations=places,
            remote=(d.get('jobLocationType') == 'TELECOMMUTE' or any('remote' in p.lower() for p in places)) or None,
            posted_at=d.get('datePosted'),
        )
    with ThreadPoolExecutor(4) as ex:
        jobs = [job for job in ex.map(read, urls) if job]
    # A few unreadable pages are tried again next run; losing most of them is a failure.
    if len(jobs) < len(urls) / 2: raise ValueError(f'meta: read only {len(jobs)} of {len(urls)} job pages')
    return jobs

# ---------- Apple ----------
# Search pages embed their results as JSON, with a short summary; the full text comes from
# the job page, read for the newest postings only.
APPLE_DETAIL_CAP = 300
_APPLE_DATA_RE = re.compile(r'__staticRouterHydrationData = JSON\.parse\("(.*?)"\);?\s*</script>', re.S)

def _apple_page(path: str) -> dict:
    page = http_get(f'https://jobs.apple.com/en-us/{path}', accept='text/html', gzipped=True).decode('utf-8', 'replace')
    found = _APPLE_DATA_RE.search(page)
    if not found: raise ValueError(f'apple: no embedded data on {path}')
    return json.loads(json.loads(f'"{found.group(1)}"'))['loaderData']

def fetch_apple(slug: str = 'apple') -> List[JobPosting]:
    first = _apple_page('search?sort=newest&page=1')['search']
    size = len(first['searchResults'])
    pages = range(2, (first['totalRecords'] + size - 1) // size + 1) if size else []
    postings: Dict[str, dict] = {}
    with ThreadPoolExecutor(4) as ex:
        for page in [first, *ex.map(lambda n: _apple_page(f'search?sort=newest&page={n}')['search'], pages)]:
            for p in page.get('searchResults') or []:   # one row per role and location
                first_seen = postings.setdefault(p['positionId'], p)
                if first_seen is not p: first_seen['locations'] = (first_seen.get('locations') or []) + (p.get('locations') or [])
        path = lambda p: f"details/{p['positionId']}/{p.get('transformedPostingTitle') or ''}"
        cutoff = (datetime.now(timezone.utc) - timedelta(days=FULL_BOARDS_DETAIL_DAYS)).isoformat()
        wanted = [p for p in postings.values() if (p.get('postDateInGMT') or '') >= cutoff][:APPLE_DETAIL_CAP]
        def detail(p: dict) -> str:
            try: d = _apple_page(path(p))['jobDetails']['jobsData']
            except (OSError, ValueError, KeyError, TypeError): return ''
            return '\n\n'.join(d[k] for k in ('jobSummary', 'description', 'minimumQualifications',
                                              'preferredQualifications') if isinstance(d.get(k), str) and d[k])
        details = dict(zip((p['positionId'] for p in wanted), ex.map(detail, wanted)))
    out = []
    for job_id, p in postings.items():
        places = [', '.join(dict.fromkeys(filter(None, (l.get('name'), l.get('stateProvince'), l.get('countryName')))))
                  for l in p.get('locations') or []]
        out.append(JobPosting(
            id=f'apple:apple:{job_id}', source='apple', source_slug=slug,
            title=p.get('postingTitle') or '', apply_url=f'https://jobs.apple.com/en-us/{path(p)}',
            description_html=details.get(job_id) or p.get('jobSummary') or None,
            department=(p.get('team') or {}).get('teamName'),
            locations=list(dict.fromkeys(l for l in places if l)), remote=p.get('homeOffice'),
            posted_at=p.get('postDateInGMT'),
        ))
    return out

# ---------- IBM ----------
def fetch_ibm(slug: str = 'ibm') -> List[JobPosting]:
    out: Dict[str, JobPosting] = {}
    for start in range(0, 10000, 100):
        hits = http_post_json('https://www-api.ibm.com/search/api/v2', {
            'appId': 'careers', 'scopes': ['careers2'], 'query': {'bool': {'must': []}}, 'size': 100, 'from': start,
            'sort': [{'dcdate': 'desc'}], '_source': ['title', 'url', 'body', 'dcdate', 'field_keyword_08',
                                                    'field_keyword_17', 'field_keyword_18', 'field_keyword_19']},
            timeout=60)['hits']
        for hit in hits['hits']:
            j = hit['_source']
            job_id = re.search(r'jobId=(\d+)', j.get('url') or '')
            if not job_id: continue
            # "AHMEDABAD, IN" is India; spelled out so it cannot read as Indiana.
            city, comma, country = (j.get('field_keyword_19') or '').rpartition(', ')
            place = f'{city}{comma}{_country_name(country)}'
            out[job_id.group(1)] = JobPosting(
                id=f'ibm:ibm:{job_id.group(1)}', source='ibm', source_slug=slug,
                title=j.get('title') or '', apply_url=j['url'], description_html=j.get('body'),
                employment_type=j.get('field_keyword_18'), department=j.get('field_keyword_08'),
                locations=[place] if place else [],
                remote=('remote' in j['field_keyword_17'].lower()) if j.get('field_keyword_17') else None,
                posted_at=j.get('dcdate'))
        if start + 100 >= hits['total']['value']: break
    return list(out.values())

# ---------- TikTok / ByteDance ----------
# Same careers system on two hosts; website-path tells the API which site is asking.
def _bytedance_jobs(source: str, api: str, website_path: str, link: str) -> List[JobPosting]:
    out: Dict[str, JobPosting] = {}
    offset, count = 0, 1
    while offset < count:
        d = http_post_json(f'{api}/api/v1/public/supplier/search/job/posts', {
            'keyword': '', 'limit': 100, 'offset': offset, 'job_category_id_list': [], 'location_code_list': [],
            'subject_id_list': [], 'recruitment_id_list': []}, timeout=60,
            headers={'website-path': website_path, 'accept-language': 'en-US'})
        if d.get('code') != 0: raise ValueError(f"{source}: {d.get('message')}")
        count = d['data'].get('count') or 0
        jobs = d['data'].get('job_post_list') or []
        if not jobs: break
        offset += len(jobs)
        for j in jobs:
            place, names = j.get('city_info'), []
            while place:
                names.append(place.get('en_name')); place = place.get('parent')
            pay = j.get('job_post_info') or {}
            text = [j.get('description'), j.get('requirement')]
            out[j['id']] = JobPosting(
                id=f"{source}:{source}:{j['id']}", source=source, source_slug=source,
                title=j.get('title') or '', apply_url=link.format(j['id']),
                description_html='\n\n'.join(t for t in text if t) or None,
                employment_type=(j.get('recruit_type') or {}).get('en_name'),
                department=(j.get('job_category') or {}).get('en_name'),
                locations=[', '.join(dict.fromkeys(filter(None, names)))] if names else [],
                salary_min=pay.get('min_salary'), salary_max=pay.get('max_salary'), salary_currency=pay.get('currency'))
    return list(out.values())

def fetch_tiktok(slug: str = 'tiktok') -> List[JobPosting]:
    return _bytedance_jobs('tiktok', 'https://api.lifeattiktok.com', 'tiktok', 'https://lifeattiktok.com/search/{}')

def fetch_bytedance(slug: str = 'bytedance') -> List[JobPosting]:
    return _bytedance_jobs('bytedance', 'https://jobs.bytedance.com', 'en',
                           'https://jobs.bytedance.com/en/position/{}/detail')

ADAPTERS = {
    'greenhouse': fetch_greenhouse,
    'lever':      fetch_lever,
    'ashby':      fetch_ashby,
    'rippling':   fetch_rippling,
    'gem':        fetch_gem,
    'workday':    fetch_workday,
    'smartrecruiters': fetch_smartrecruiters,
    'workable':   fetch_workable,
    'oracle':     fetch_oracle,
    'icims':      fetch_icims,
    'eightfold':  fetch_eightfold,
    'successfactors': fetch_successfactors,
    'amazon':     fetch_amazon,
    'meta':       fetch_meta,
    'apple':      fetch_apple,
    'ibm':        fetch_ibm,
    'tiktok':     fetch_tiktok,
    'bytedance':  fetch_bytedance,
}
# Sources that are one task rather than one per board; they need no slug file.
SINGLE_TASK = {'workable': WORKABLE_FEED_SLUG,
               **{ats: ats for ats in ('amazon', 'meta', 'apple', 'ibm', 'tiktok', 'bytedance')}}
# iCIMS is opt-in (--ats icims) until it has been run against live portals.
DEFAULT_ATS = [ats for ats in ADAPTERS if ats != 'icims']

# Errors that mean the board itself is gone, not that the fetch went wrong. Workday
# answers 422 for a retired career site.
GONE_STATUS = {404, 410, 422}
# Rippling answers 403 to everything once it sees too many connections (each tenant also
# opens 4 detail threads), so it gets its own small pool instead of the shared one.
# Workday's pool only has to keep its Pacer busy; the rest would just queue for a turn.
SOURCE_WORKERS = {'rippling': 4, 'workday': 64, 'icims': 8, 'eightfold': 8, 'successfactors': 12}
RETRY_WORKERS = 8
# A board that has been gone this many runs in a row is only re-checked on every
# DEAD_RECHECK_EVERY-th run after that.
DEAD_AFTER = 7
DEAD_RECHECK_EVERY = 7

def error_kind(err: Exception) -> str:
    return f'HTTP {err.code}' if isinstance(err, urllib.error.HTTPError) else type(err).__name__

def is_gone(err: Exception) -> bool:
    return isinstance(err, urllib.error.HTTPError) and err.code in GONE_STATUS

def run_adapter(ats: str, slug: str) -> tuple:
    try:
        return (ats, slug, ADAPTERS[ats](slug), None)
    except Exception as e:
        # Failures are kept for the retry pass, and an HTTPError keeps its connection open:
        # on 2026-12-27 those used up launchd's 256 files and every later lookup failed.
        if isinstance(e, urllib.error.HTTPError): e.close()
        return (ats, slug, [], e)

# At the pace Workday tolerates, one run cannot reach all ~7k boards. So the boards visited
# longest ago go first, and a board not reached keeps its last good rows for a few days
# instead of vanishing from the snapshot. The other sources here reuse the same file when a
# fetch fails, and to publish a description only the first time a job appears.
CARRY_SOURCES = {'workday', 'eightfold', 'successfactors', 'amazon', 'meta', 'apple', 'ibm', 'tiktok', 'bytedance'}
DESCRIBE_ONCE = {'successfactors', 'amazon', 'ibm', 'tiktok', 'bytedance'}   # lists already include descriptions
CARRY_MAX_DAYS = 5

class CarryOver:
    """Last good rows per board, one "day<TAB>ats:slug<TAB>[rows]" line each (gzip)."""
    def __init__(self) -> None:
        self.boards: Dict[str, tuple] = {}   # 'ats:slug' -> (day, rows as JSON text)
        self.today = datetime.now(timezone.utc).date()

    def load(self, path: str) -> None:
        self.boards = {}
        try:
            with gzip.open(path, 'rt', encoding='utf-8') as f:
                for line in f:
                    day, key, rows = line.rstrip('\n').split('\t', 2)
                    datetime.fromisoformat(day)
                    self.boards[key] = (day, rows)
        except (OSError, EOFError, ValueError) as e:
            if not isinstance(e, FileNotFoundError):
                print(f'WARN: carry-over file {path} unreadable past {len(self.boards)} boards: {e}', file=sys.stderr)

    def _age(self, key: str) -> Optional[int]:
        if key not in self.boards: return None
        return (self.today - datetime.fromisoformat(self.boards[key][0]).date()).days

    def days_since(self, ats: str, slug: str) -> Optional[int]:
        return self._age(f'{ats}:{slug}')

    def keep(self, ats: str, slug: str, jobs: List[JobPosting]) -> None:
        # The published dataset gives each description once, so carried rows go without it.
        rows = [{**asdict(jp), 'description_html': None if FULL_BOARDS else jp.description_html} for jp in jobs]
        self.boards[f'{ats}:{slug}'] = (self.today.isoformat(), json.dumps(rows))

    def rows(self, ats: str, slug: str) -> Optional[List[dict]]:
        age = self.days_since(ats, slug)
        return json.loads(self.boards[f'{ats}:{slug}'][1]) if age is not None and age <= CARRY_MAX_DAYS else None

    def save(self, path: str) -> None:
        tmp = f'{path}.tmp'
        with gzip.open(tmp, 'wt', encoding='utf-8', compresslevel=5) as f:
            for key, (day, rows) in self.boards.items():
                if self._age(key) <= CARRY_MAX_DAYS: f.write(f'{day}\t{key}\t{rows}\n')
        os.replace(tmp, path)

CARRY = CarryOver()

def load_dead(path: str) -> Dict[str, int]:
    """{"ats:slug": consecutive runs the board has been gone}"""
    try:
        with open(path) as f:
            return {k: int(v) for k, v in json.load(f).items()}
    except (OSError, ValueError, AttributeError):
        return {}

def skip_dead(misses: int) -> bool:
    return misses >= DEAD_AFTER and (misses - DEAD_AFTER) % DEAD_RECHECK_EVERY != DEAD_RECHECK_EVERY - 1

def run_tasks(tasks: List[tuple], workers: int):
    """Yield (ats, slug, jobs, error) as tenants finish, each capped source in its own pool."""
    pools = {ats: ThreadPoolExecutor(min(n, workers)) for ats, n in SOURCE_WORKERS.items()
             if any(task[0] == ats for task in tasks)}
    shared = ThreadPoolExecutor(workers)
    try:
        futs = [pools.get(ats, shared).submit(run_adapter, ats, slug) for ats, slug in tasks]
        for f in as_completed(futs):
            yield f.result()
    finally:
        for pool in [shared, *pools.values()]:
            pool.shutdown(cancel_futures=True)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--slug-dir', default='slugs', help='dir with cc_{ats}_FINAL.txt files')
    ap.add_argument('--out', default='oa_jobs.jsonl')
    ap.add_argument('--limit', type=int, default=0, help='max slugs per ATS (0=all)')
    ap.add_argument('--workers', type=int, default=8)
    ap.add_argument('--stats', default='', help='write per-ATS tenant ok/err and job counts as JSON')
    ap.add_argument('--ats', default=','.join(DEFAULT_ATS))
    ap.add_argument('--suffix', default='FINAL', help='slug file suffix (FINAL or NEW)')
    ap.add_argument('--full-boards', action='store_true',
                    help='keep every Workday/SmartRecruiters posting (for the published dataset); '
                         'details only for postings from the last FULL_BOARDS_DETAIL_DAYS days')
    ap.add_argument('--skip-slugs', default='', help='boards to leave out, as comma-separated ats:slug')
    ap.add_argument('--retry-minutes', type=float, default=20,
                    help='time budget for a second, slower pass over tenants that failed for a '
                         'reason other than a missing board (0 disables)')
    ap.add_argument('--dead-slugs', default='',
                    help='JSON file counting runs each board has been gone; long-gone boards are '
                         f're-checked every {DEAD_RECHECK_EVERY} runs instead of every run')
    ap.add_argument('--paced-minutes', type=float, default=120,
                    help=f'time budget for each source paced to stay under its rate limit '
                         f'({", ".join(PACERS)}; 0 = no limit)')
    ap.add_argument('--carry-over', default='',
                    help=f'gzip file with the last good rows of each board of {", ".join(sorted(CARRY_SOURCES))}; '
                         f'boards that fail or are not reached reuse them for up to {CARRY_MAX_DAYS} days')
    args = ap.parse_args()
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)   # launchd starts jobs with 256
    if soft < 4096: resource.setrlimit(resource.RLIMIT_NOFILE, (4096 if hard == resource.RLIM_INFINITY else min(4096, hard), hard))
    global FULL_BOARDS
    FULL_BOARDS = args.full_boards

    dead = load_dead(args.dead_slugs) if args.dead_slugs else {}
    by_ats: Dict[str, Dict[str, Any]] = {}
    def stat(ats: str) -> Dict[str, Any]:
        # tenants_err covers every failure; tenants_gone is the part of it that is a missing
        # board, tenants_carried the part filled in from an earlier run.
        return by_ats.setdefault(ats, {'tenants_ok': 0, 'tenants_err': 0, 'tenants_gone': 0,
                                       'tenants_skipped_dead': 0, 'tenants_carried': 0, 'jobs': 0, 'errors': {}})
    skipped = set(args.skip_slugs.split(','))
    tasks = []
    for ats in args.ats.split(','):
        if ats in SINGLE_TASK:
            tasks.append((ats, SINGLE_TASK[ats])); continue
        path = f'{args.slug_dir}/cc_{ats}_{args.suffix}.txt'
        try:
            slugs = [ln.strip() for ln in open(path) if ln.strip()]
        except FileNotFoundError:
            print(f'WARN: no slug file for {ats} at {path}', file=sys.stderr); continue
        if args.limit: slugs = slugs[:args.limit]
        for s in slugs:
            key = f'{ats}:{s}'
            if key in skipped: continue
            if skip_dead(dead.get(key, 0)):
                dead[key] += 1; stat(ats)['tenants_skipped_dead'] += 1
            else:
                tasks.append((ats, s))
    # Longest jobs first: Workday and Rippling tenants each need many detail calls, and
    # queued last they left the pool idling on a long tail (2h fetch, 2026-09-23).
    slow_first = {'workday': 0, 'rippling': 1, 'smartrecruiters': 2, 'successfactors': 2, 'amazon': 2, 'apple': 2, 'meta': 2}
    if args.carry_over: CARRY.load(args.carry_over)
    # Within a paced source, longest-unvisited boards first (never visited ones lead), in random order within a day.
    random.shuffle(tasks)
    def order(task: tuple) -> tuple:
        since = CARRY.days_since(*task) if task[0] in PACERS else 0
        return slow_first.get(task[0], 3), float('-inf') if since is None else -since
    tasks.sort(key=order)
    for pacer in PACERS.values(): pacer.start(args.paced_minutes)

    print(f'tasks: {len(tasks)} total, workers={args.workers}', file=sys.stderr)
    failed: Dict[tuple, Exception] = {}
    jobs_total = 0
    with open(args.out, 'w') as out_f:
        def keep(ats: str, slug: str, jobs: List[JobPosting]) -> None:
            nonlocal jobs_total
            stat(ats)['tenants_ok'] += 1
            if ats in CARRY_SOURCES and args.carry_over:
                seen = {row['id'] for row in CARRY.rows(ats, slug) or []} if FULL_BOARDS and ats in DESCRIBE_ONCE else ()
                CARRY.keep(ats, slug, jobs)
                for jp in jobs:
                    if jp.id in seen: jp.description_html = None
            for jp in jobs:
                out_f.write(json.dumps(asdict(jp)) + '\n')
            jobs_total += len(jobs); stat(ats)['jobs'] += len(jobs)

        shown: Dict[str, int] = {}
        for i, (ats, slug, jobs, err) in enumerate(run_tasks(tasks, args.workers), 1):
            if err is None:
                keep(ats, slug, jobs)
            else:
                failed[(ats, slug)] = err
                shown[ats] = shown.get(ats, 0) + 1
                if shown[ats] <= 10: print(f'  ERR {ats}:{slug} → {type(err).__name__}: {err}', file=sys.stderr)
            if i % 50 == 0 or i == len(tasks):
                print(f'  progress {i}/{len(tasks)} ok={i - len(failed)} err={len(failed)} jobs={jobs_total}', file=sys.stderr)

        # A 403 is a refusal, not a hiccup, so it is not retried.
        retry = [task for task, err in failed.items()
                 if not is_gone(err) and error_kind(err) not in ('HTTP 403', 'BudgetSpent')]
        if retry and args.retry_minutes > 0:
            print(f'retry pass: {len(retry)} tenants, up to {args.retry_minutes:g} min', file=sys.stderr)
            deadline, recovered = time.monotonic() + args.retry_minutes * 60, 0
            chunk = RETRY_WORKERS * 4
            for start in range(0, len(retry), chunk):
                if time.monotonic() > deadline: break
                for ats, slug, jobs, err in run_tasks(retry[start:start + chunk], RETRY_WORKERS):
                    if err is None:
                        keep(ats, slug, jobs); del failed[(ats, slug)]; recovered += 1
                    else:
                        failed[(ats, slug)] = err
            print(f'retry pass: recovered {recovered}', file=sys.stderr)

        for (ats, slug), err in failed.items():
            if ats not in CARRY_SOURCES or not args.carry_over or is_gone(err): continue
            if (rows := CARRY.rows(ats, slug)) is None: continue
            for row in rows: out_f.write(json.dumps(row) + '\n')
            jobs_total += len(rows)
            stat(ats)['jobs'] += len(rows); stat(ats)['tenants_carried'] += 1
    if args.carry_over: CARRY.save(args.carry_over)

    for (ats, _slug), err in failed.items():
        s = stat(ats)
        s['tenants_err'] += 1; s['tenants_gone'] += is_gone(err)
        s['errors'][error_kind(err)] = s['errors'].get(error_kind(err), 0) + 1
    if args.dead_slugs:
        for ats, slug in tasks:
            key, err = f'{ats}:{slug}', failed.get((ats, slug))
            if err is None: dead.pop(key, None)
            elif is_gone(err): dead[key] = dead.get(key, 0) + 1
        with open(args.dead_slugs, 'w') as f:
            json.dump(dead, f, indent=0, sort_keys=True)

    for ats, pacer in PACERS.items():
        if ats in by_ats:
            print(f"{ats}: {by_ats[ats]['tenants_carried']} boards carried over, {pacer.throttled} throttled "
                  f"responses, {pacer.pauses} pauses, final rate {pacer.rate:.1f}/s", file=sys.stderr)
    ok = sum(s['tenants_ok'] for s in by_ats.values())
    print(f'\nDONE: {ok} tenants ok, {len(failed)} tenants err, {jobs_total} jobs written to {args.out}')
    print(f'{"ATS":<16}{"ok":>6}{"err":>6}{"gone":>6}{"skip":>6}{"jobs":>10}  errors')
    for ats, s in by_ats.items():
        kinds = ', '.join(f'{k} x{n}' for k, n in sorted(s['errors'].items(), key=lambda kv: -kv[1])[:5])
        print(f'{ats:<16}{s["tenants_ok"]:>6}{s["tenants_err"]:>6}{s["tenants_gone"]:>6}'
              f'{s["tenants_skipped_dead"]:>6}{s["jobs"]:>10}  {kinds}')
    if args.stats:
        with open(args.stats, 'w') as f:
            json.dump(by_ats, f, indent=2, sort_keys=True)

if __name__ == '__main__':
    main()
