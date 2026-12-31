import contextlib
import gzip
import io
import json
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

import oa_adapter
from scripts import check_refresh

FEED = b"""<?xml version="1.0" encoding="utf-8"?>
<source>
  <publisher>Workable</publisher>
  <job>
    <title><![CDATA[Software Engineer]]></title>
    <date><![CDATA[Mon, 21 Sep 2026 14:05:00 UTC]]></date>
    <referencenumber><![CDATA[ABC123]]></referencenumber>
    <url><![CDATA[https://apply.workable.com/j/ABC123]]></url>
    <company><![CDATA[Acme Robotics, Inc.]]></company>
    <city><![CDATA[New York]]></city>
    <state><![CDATA[New York]]></state>
    <country><![CDATA[US]]></country>
    <remote><![CDATA[false]]></remote>
    <description><![CDATA[<p>Build things.</p>]]></description>
    <jobtype><![CDATA[Full-time]]></jobtype>
    <category><![CDATA[Engineering]]></category>
  </job>
  <job>
    <title><![CDATA[Software Engineer]]></title>
    <date><![CDATA[Mon, 21 Sep 2026 14:05:00 UTC]]></date>
    <referencenumber><![CDATA[ABC123]]></referencenumber>
    <url><![CDATA[https://apply.workable.com/j/ABC123]]></url>
    <company><![CDATA[Acme Robotics, Inc.]]></company>
    <city><![CDATA[Toronto]]></city><state><![CDATA[Ontario]]></state><country><![CDATA[CA]]></country>
    <remote><![CDATA[false]]></remote>
    <description><![CDATA[<p>Build things.</p>]]></description>
  </job>
  <job>
    <title><![CDATA[Data Engineer]]></title>
    <date><![CDATA[not a date]]></date>
    <referencenumber><![CDATA[XYZ]]></referencenumber>
    <url><![CDATA[]]></url>
    <company><![CDATA[Beta]]></company>
    <city><![CDATA[]]></city><state><![CDATA[]]></state><country><![CDATA[CA]]></country>
    <remote><![CDATA[true]]></remote>
    <description><![CDATA[]]></description>
  </job>
</source>
"""


class WorkableFeedTest(unittest.TestCase):
    @mock.patch('oa_adapter.urllib.request.urlopen')
    def test_feed_jobs_map_to_postings(self, urlopen: mock.Mock) -> None:
        response = io.BytesIO(gzip.compress(FEED))
        response.headers = {'Content-Encoding': 'gzip'}
        urlopen.return_value.__enter__.return_value = response
        first, second = oa_adapter.fetch_workable()
        self.assertEqual(first.id, 'workable:acme-robotics-inc:ABC123')
        self.assertEqual(first.source_slug, 'acme-robotics-inc')
        self.assertEqual(first.apply_url, 'https://apply.workable.com/j/ABC123')
        self.assertEqual(first.locations, ['New York, New York, United States', 'Toronto, Ontario, Canada'])  # merged duplicate
        self.assertIs(first.remote, False)
        self.assertEqual(first.posted_at, '2026-09-21T14:05:00Z')
        self.assertEqual(first.description_html, '<p>Build things.</p>')
        self.assertEqual((first.employment_type, first.department), ('Full-time', 'Engineering'))
        self.assertEqual(second.apply_url, 'https://apply.workable.com/j/XYZ')
        self.assertEqual(second.locations, ['Canada'])
        self.assertIs(second.remote, True)
        self.assertIsNone(second.posted_at)
        self.assertIsNone(second.description_html)

    def test_country_codes_become_names_so_they_cannot_read_as_states(self) -> None:
        self.assertEqual(oa_adapter._country_name('CO'), 'Colombia')
        self.assertEqual(oa_adapter._country_name('ID'), 'Indonesia')
        self.assertEqual(oa_adapter._country_name('US'), 'United States')
        self.assertEqual(oa_adapter._country_name(''), '')


def http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError('u', code, 'x', None, None)


class RefreshRunTest(unittest.TestCase):
    def refresh(self, adapter, dead: dict | None = None) -> tuple[dict, list, dict]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'cc_lever_FINAL.txt').write_text('good\nflaky\ngone\nrefused\n')
            (root / 'dead.json').write_text(json.dumps(dead or {}))
            argv = ['oa_adapter.py', '--slug-dir', directory, '--ats', 'lever', '--out', str(root / 'o'),
                    '--stats', str(root / 's'), '--dead-slugs', str(root / 'dead.json')]
            with mock.patch('sys.argv', argv), mock.patch.dict(oa_adapter.ADAPTERS, {'lever': adapter}), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                oa_adapter.main()
            rows = [json.loads(line)['source_slug'] for line in (root / 'o').read_text().splitlines()]
            return json.loads((root / 's').read_text())['lever'], rows, json.loads((root / 'dead.json').read_text())

    def test_retry_recovers_transient_failures_and_separates_gone_boards(self) -> None:
        calls: list[str] = []

        def adapter(slug: str) -> list:
            calls.append(slug)
            if slug == 'gone': raise http_error(404)
            if slug == 'refused': raise http_error(403)
            if slug == 'flaky' and calls.count('flaky') == 1: raise http_error(429)
            return [oa_adapter.JobPosting(id=slug, source='lever', source_slug=slug, title='t', apply_url='u')]

        stats, rows, dead = self.refresh(adapter)
        self.assertEqual(sorted(rows), ['flaky', 'good'])
        self.assertEqual((stats['tenants_ok'], stats['tenants_err'], stats['tenants_gone']), (2, 2, 1))
        self.assertEqual(stats['errors'], {'HTTP 404': 1, 'HTTP 403': 1})
        self.assertEqual((calls.count('gone'), calls.count('refused')), (1, 1))
        self.assertEqual(dead, {'lever:gone': 1})

    def test_failed_boards_release_their_connection(self) -> None:
        body = io.BytesIO(b'gone')
        error = urllib.error.HTTPError('u', 404, 'x', {}, body)
        with mock.patch.dict(oa_adapter.ADAPTERS, {'lever': mock.Mock(side_effect=error)}):
            self.assertIs(oa_adapter.run_adapter('lever', 'x')[3], error)
        self.assertTrue(body.closed)

    def test_long_gone_boards_are_skipped_then_rechecked(self) -> None:
        adapter = mock.Mock(side_effect=http_error(404))
        stats, _, dead = self.refresh(adapter, {'lever:gone': oa_adapter.DEAD_AFTER})
        self.assertNotIn('gone', [call.args[0] for call in adapter.call_args_list])
        self.assertEqual((stats['tenants_skipped_dead'], dead['lever:gone']), (1, oa_adapter.DEAD_AFTER + 1))
        due = oa_adapter.DEAD_AFTER + oa_adapter.DEAD_RECHECK_EVERY - 1
        back = mock.Mock(return_value=[])
        _, _, dead = self.refresh(back, {'lever:gone': due})
        self.assertIn('gone', [call.args[0] for call in back.call_args_list])
        self.assertNotIn('lever:gone', dead)


class CheckRefreshTest(unittest.TestCase):
    def test_reports_missing_and_mostly_failed_sources_but_not_gone_boards(self) -> None:
        stats = {
            'greenhouse': {'tenants_ok': 60, 'tenants_err': 40, 'tenants_gone': 39, 'jobs': 9},
            'workday': {'tenants_ok': 30, 'tenants_err': 70, 'tenants_gone': 5, 'jobs': 9, 'errors': {'HTTP 429': 65}},
            'rippling': {'tenants_ok': 0, 'tenants_err': 9, 'tenants_gone': 0, 'jobs': 0, 'errors': {'HTTP 403': 9}},
        }
        found = check_refresh.problems(stats, ['greenhouse', 'workday', 'rippling', 'gem'], 0.25)
        self.assertEqual([line.split(':')[0] for line in found], ['workday', 'rippling', 'gem'])
        self.assertIn('HTTP 429 x65', found[0])

    def test_carried_over_boards_are_not_a_loss(self) -> None:
        stats = {'workday': {'tenants_ok': 30, 'tenants_err': 70, 'tenants_gone': 5, 'tenants_carried': 60, 'jobs': 9}}
        self.assertEqual(check_refresh.problems(stats, ['workday'], 0.25), [])
        # Carried boards still count as live: 20 of 95 missing, not 20 of 35.
        stats['workday'].update(tenants_ok=15, tenants_err=85, tenants_carried=60)
        self.assertEqual(check_refresh.problems(stats, ['workday'], 0.25), [])

    def test_known_missing_sources_only_warn(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 's'
            path.write_text(json.dumps({'lever': {'tenants_ok': 1, 'jobs': 1}}))
            for expect, code in (('lever,rippling', 0), ('lever,rippling,gem', 1)):
                argv = ['check_refresh.py', str(path), '--expect', expect, '--warn-only', 'rippling']
                with mock.patch('sys.argv', argv), mock.patch.dict('os.environ', {'GITHUB_STEP_SUMMARY': ''}), \
                        contextlib.redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(check_refresh.main(), code)
                self.assertIn('::warning title=Incomplete dataset refresh::rippling', out.getvalue())


class PacerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.now = 1000.0
        def sleep(seconds: float) -> None: self.now += seconds
        for name, fake in (('monotonic', lambda: self.now), ('sleep', sleep)):
            patcher = mock.patch.object(oa_adapter.time, name, fake)
            patcher.start(); self.addCleanup(patcher.stop)

    def test_spaces_requests_and_stops_at_the_deadline(self) -> None:
        pacer = oa_adapter.Pacer(rate=2)
        pacer.start(minutes=1 / 60)
        self.assertEqual([pacer.wait() for _ in range(3)], [1000.0, 1000.5, 1001.0])
        with self.assertRaises(oa_adapter.BudgetSpent):
            pacer.wait(); pacer.wait()

    def test_stray_429s_do_not_pause_but_a_burst_pauses_once(self) -> None:
        pacer = oa_adapter.Pacer(rate=4, pause=30)
        sent = pacer.wait()
        for _ in range(pacer.limit - 1): pacer.throttle(sent)
        self.assertEqual((pacer.pauses, pacer.rate), (0, 4))
        self.now += 1
        pacer.throttle(self.now)
        for _ in range(pacer.WINDOW): pacer.throttle(sent)   # still in flight when the pause began
        self.assertEqual(pacer.pauses, 1)
        self.assertLess(pacer.rate, 4)
        self.assertEqual(pacer.wait(), 1031.0)


class CarryOverTest(unittest.TestCase):
    def run_workday(self, root: Path, adapter) -> tuple[dict, list]:
        argv = ['oa_adapter.py', '--slug-dir', str(root), '--ats', 'workday', '--out', str(root / 'o'),
                '--stats', str(root / 's'), '--retry-minutes', '0', '--workers', '1',
                '--carry-over', str(root / 'last.gz')]
        with mock.patch('sys.argv', argv), mock.patch.dict(oa_adapter.ADAPTERS, {'workday': adapter}), \
                mock.patch.object(oa_adapter, 'CARRY', oa_adapter.CarryOver()), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            oa_adapter.main()
        rows = [json.loads(line)['id'] for line in (root / 'o').read_text().splitlines()]
        return json.loads((root / 's').read_text())['workday'], sorted(rows)

    def test_unreached_boards_reuse_recent_rows_and_go_first(self) -> None:
        job = lambda slug: oa_adapter.JobPosting(id=slug, source='workday', source_slug=slug, title='t', apply_url='u')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'cc_workday_FINAL.txt').write_text('a/wd1/x\nb/wd1/x\nold/wd1/x\ngone/wd1/x\n')
            today = oa_adapter.datetime.now(oa_adapter.timezone.utc).date()
            day = lambda n: (today - oa_adapter.timedelta(days=n)).isoformat()
            with gzip.open(root / 'last.gz', 'wt') as f:
                for slug, age in (('a', 1), ('b', 2), ('old', oa_adapter.CARRY_MAX_DAYS + 1), ('gone', 1)):
                    f.write(f'{day(age)}\tworkday:{slug}/wd1/x\t[{{"id": "{slug}-before"}}]\n')
            calls: list[str] = []

            def adapter(slug: str) -> list:
                calls.append(slug[0])
                if slug.startswith('a'): return [job('a-now')]
                if slug.startswith('gone'): raise http_error(404)
                raise oa_adapter.BudgetSpent()

            stats, rows = self.run_workday(root, adapter)
            self.assertEqual(calls[:2], ['o', 'b'])
            self.assertEqual(rows, ['a-now', 'b-before'])
            self.assertEqual((stats['tenants_ok'], stats['tenants_err'], stats['tenants_carried'], stats['jobs']),
                             (1, 3, 1, 2))
            # The fresh rows were saved, so the next run can carry them in turn.
            _, rows = self.run_workday(root, mock.Mock(side_effect=http_error(429)))
            self.assertIn('a-now', rows)


class OracleTest(unittest.TestCase):
    def test_lists_the_whole_host_and_details_only_recent_jobs(self) -> None:
        today = oa_adapter.datetime.now(oa_adapter.timezone.utc).date().isoformat()
        first = [{'Id': str(n), 'Title': 'Old', 'PostedDate': '2020-01-01', 'PrimaryLocation': 'Oslo'} for n in range(200)]
        first[0] = {'Id': '0', 'Title': 'New', 'PostedDate': today, 'PrimaryLocation': 'Austin, TX, United States',
                    'WorkplaceTypeCode': 'ORA_REMOTE', 'secondaryLocations': [{'Name': 'Reno, NV, United States'}]}
        urls: list[str] = []

        def fetch(url: str, timeout: int = 0) -> dict:
            urls.append(url)
            if 'RequisitionDetails' in url:
                return {'items': [{'ExternalDescriptionStr': '<p>d</p>', 'ExternalPostedStartDate': today + 'T01:00:00+00:00'}]}
            last = [{'Id': '200', 'Title': 'Last', 'PostedDate': '2020-01-01'}]
            return {'items': [{'TotalJobsCount': 201, 'requisitionList': first if 'offset=0,' in url else last}]}

        with mock.patch.object(oa_adapter, 'http_json', fetch), mock.patch.object(oa_adapter, 'FULL_BOARDS', True):
            jobs = oa_adapter.fetch_oracle('x.fa.us2.oraclecloud.com/CX_1')
        self.assertEqual((len(jobs), len(urls)), (201, 3))
        self.assertEqual((jobs[0].id, jobs[0].remote, jobs[0].description_html), ('oracle:x.fa.us2.oraclecloud.com:0', True, '<p>d</p>'))
        self.assertEqual(jobs[0].locations, ['Austin, TX, United States', 'Reno, NV, United States'])
        self.assertTrue(jobs[0].apply_url.endswith('/sites/CX_1/job/0'))
        self.assertIsNone(jobs[1].description_html)

    def test_nightly_fetch_keeps_only_recent_role_like_jobs_with_descriptions(self) -> None:
        now = oa_adapter.datetime.now(oa_adapter.timezone.utc).date()
        day = lambda n: (now - oa_adapter.timedelta(days=n)).isoformat()
        listed = [{'Id': '1', 'Title': 'Software Engineer', 'PostedDate': day(20)},
                  {'Id': '2', 'Title': 'Cashier', 'PostedDate': day(1)},
                  {'Id': '3', 'Title': 'Software Engineer', 'PostedDate': day(90)}]
        with mock.patch.object(oa_adapter, 'http_json', lambda url, timeout=0: {'items': [
                {'ExternalDescriptionStr': 'd'} if 'RequisitionDetails' in url else {'TotalJobsCount': 3, 'requisitionList': listed}]}):
            jobs = oa_adapter.fetch_oracle('x.fa.us2.oraclecloud.com/CX_1')
        self.assertEqual([(job.id.split(':')[-1], job.description_html) for job in jobs], [('1', 'd')])


class IcimsTest(unittest.TestCase):
    # Trimmed from a Common Crawl copy of a live search page.
    CARD = """<li class="iCIMS_JobCardItem"><div class="row"><div class="col-xs-12 title">
<a href="https://careers-x.icims.com/jobs/{id}/a-%26-b/job?in_iframe=1" class="iCIMS_Anchor" title="{id} - A">
<span class="sr-only field-label">Title</span><h3 >\nA &amp; B</h3></a></div>
<dl class="iCIMS_JobHeaderGroup"><div class="iCIMS_JobHeaderTag"><dt class="iCIMS_JobHeaderField"><span
 class="sr-only field-label">Job Locations</span></dt><dd class="iCIMS_JobHeaderData"><span >\nUS-VA-Herndon</span></dd></div>
<div class="iCIMS_JobHeaderTag"><dt class="iCIMS_JobHeaderField">Type</dt><dd class="iCIMS_JobHeaderData"><span >
Full Time</span></dd></div></dl></div></li>
"""

    def test_parses_cards_and_job_pages(self) -> None:
        listing = '<ul class="container-fluid iCIMS_JobsTable">' + ''.join(
            self.CARD.replace('{id}', str(n)) for n in range(1, 13)) + '</ul> Page 1 of 1'
        posting = {'@type': 'JobPosting', 'title': 'A & B', 'description': '<p>d</p>', 'datePosted': '2026-12-01',
                   'employmentType': 'OTHER', 'jobLocation': [{'address': {
                       'addressLocality': 'Hutto', 'addressRegion': 'TX', 'addressCountry': 'US'}}]}

        def fetch(url: str, accept: str = '') -> bytes:
            return (listing if '/search?' in url else
                    f'<script type="application/ld+json">{json.dumps(posting)}</script>').encode()

        with mock.patch.object(oa_adapter, 'http_get', fetch):
            jobs = {job.id: job for job in oa_adapter.fetch_icims('careers-x')}
        self.assertEqual(len(jobs), 12)
        old, new = jobs['icims:careers-x:1'], jobs['icims:careers-x:12']
        self.assertEqual((old.title, old.locations, old.employment_type, old.description_html),
                         ('A & B', ['US-VA-Herndon'], 'Full Time', None))
        self.assertEqual((new.locations, new.description_html, new.employment_type), (['Hutto, TX, US'], '<p>d</p>', 'Full Time'))
        self.assertEqual(new.apply_url, 'https://careers-x.icims.com/jobs/12/a-%26-b/job')
        self.assertNotIn('icims', oa_adapter.DEFAULT_ATS)



class EmployerSiteTest(unittest.TestCase):
    def test_eightfold_falls_back_to_the_older_api(self) -> None:
        pages = {0: [{'id': n, 'name': f'job {n}', 'locations': ['Austin, TX'], 't_create': 1} for n in range(10)],
                 10: [{'id': 10, 'name': 'job 10', 'location': 'Remote', 't_create': 1, 'work_location_option': 'remote_local',
                       'canonicalPositionUrl': 'https://jobs.x.com/careers/job/10'}]}

        def fetch(url: str, timeout: int = 0) -> dict:
            if 'pcsx' in url:
                raise urllib.error.HTTPError(url, 403, 'Forbidden', {}, io.BytesIO(b'{"message": "PCSX is not enabled"}'))
            return {'count': 11, 'positions': pages[int(url.split('start=')[1].split('&')[0])]}

        with mock.patch.object(oa_adapter, 'http_json', fetch), mock.patch.object(oa_adapter, 'FULL_BOARDS', True):
            jobs = oa_adapter.fetch_eightfold('x.eightfold.ai/x.com')
        self.assertEqual(len(jobs), 11)
        self.assertEqual((jobs[10].remote, jobs[10].locations, jobs[10].apply_url),
                         (True, ['Remote'], 'https://jobs.x.com/careers/job/10'))

    def test_eightfold_nightly_fetch_stops_at_old_jobs_and_reads_candidates(self) -> None:
        now = oa_adapter.time.time()
        job = lambda n, name, days: {'id': n, 'name': name, 'postedTs': now - days * 86400}
        pages = {0: [job(1, 'Software Engineer', 1), job(2, 'Barista', 1)], 2: [job(3, 'Software Engineer', 60)],
                 3: [job(4, 'Software Engineer', 61)]}
        asked: list[str] = []

        def fetch(url: str, timeout: int = 0) -> dict:
            asked.append(url)
            if 'position_details' in url: return {'data': {'jobDescription': 'd'}}
            return {'data': {'count': 4, 'positions': pages[int(url.split('start=')[1].split('&')[0])]}}

        with mock.patch.object(oa_adapter, 'http_json', fetch):
            jobs = oa_adapter.fetch_eightfold('x.eightfold.ai/x.com')
        self.assertEqual([(j.title, j.description_html) for j in jobs], [('Software Engineer', 'd')])
        self.assertEqual(len(asked), 3)

    def test_eightfold_block_stops_the_source(self) -> None:
        blocked = urllib.error.HTTPError('u', 403, 'Forbidden', {}, io.BytesIO(b'<!DOCTYPE HTML>'))
        pacer = oa_adapter.Pacer()
        with mock.patch.object(oa_adapter, 'http_json', side_effect=blocked), \
                mock.patch.dict(oa_adapter.PACERS, {'eightfold': pacer}):
            with self.assertRaises(oa_adapter.BudgetSpent): oa_adapter.fetch_eightfold('x.eightfold.ai/x.com')
            with self.assertRaises(oa_adapter.BudgetSpent): pacer.wait()

    def test_successfactors_feed_merges_locations_and_unescapes(self) -> None:
        item = ('<item><title>R&amp;D Lead (Oslo, NO)</title><description><![CDATA[&lt;p&gt;d\x0b&lt;/p&gt;]]></description>'
                '<link>https://jobs.x.com/job/a/7/</link><g:id>7</g:id><g:location>{}</g:location></item>')
        feed = ('<?xml version="1.0"?><rss xmlns:g="http://base.google.com/ns/1.0"><channel>'
                + item.format('Oslo, NO') + item.format('Bergen, NO') + '</channel></rss>').encode()
        with mock.patch.object(oa_adapter, 'http_get', return_value=feed):
            [job] = oa_adapter.fetch_successfactors('jobs.x.com')
        self.assertEqual((job.title, job.description_html, job.locations),
                         ('R&D Lead', '<p>d</p>', ['Oslo, NO', 'Bergen, NO']))

    def test_amazon_splits_a_country_over_the_result_cap(self) -> None:
        asked: list[str] = []

        def fetch(url: str, timeout: int = 0) -> dict:
            query = oa_adapter.urllib.parse.parse_qs(url.split('?')[1])
            if facet := query.get('facets[]'):
                rows = ([{'USA': 12000}, {'IND': 1}] if facet == ['normalized_country_code'] else [{'Design': 150}])
                return {'facets': {f'{facet[0]}_facet': rows}, 'jobs': []}
            asked.append(f"{query['normalized_country_code[]'][0]}/{query.get('category[]', ['-'])[0]}/{query['offset'][0]}")
            return {'jobs': [{'id_icims': asked[-1], 'job_path': '/en/jobs/1', 'posted_date': 'December 25, 2026',
                              'locations': ['{"normalizedLocation": "Reno, Nevada, USA"}']}]}

        with mock.patch.object(oa_adapter, 'http_json', fetch):
            jobs = oa_adapter.fetch_amazon()
        self.assertEqual(sorted(asked), ['IND/-/0', 'USA/Design/0', 'USA/Design/100'])
        self.assertEqual((jobs[0].posted_at, jobs[0].locations), ('2026-12-25', ['Reno, Nevada, USA']))

    def test_meta_reads_only_pages_it_has_not_seen(self) -> None:
        sitemap = ''.join(f'<loc>https://www.metacareers.com/profile/job_details/{n}/</loc>' for n in (1, 2))
        page = ('<script type="application/ld+json" nonce="x">' + json.dumps(
            {'@type': 'JobPosting', 'title': 'New', 'description': 'd', 'jobLocation': [{'name': 'Bellevue, WA'}]}) + '</script>')
        read: list[str] = []

        def fetch(url: str, **_) -> bytes:
            read.append(url)
            return (sitemap if 'sitemap' in url else page).encode()

        carry = oa_adapter.CarryOver()
        carry.keep('meta', 'meta', [oa_adapter.JobPosting(id='meta:meta:1', source='meta', source_slug='meta', title='Old', apply_url='u')])
        with mock.patch.object(oa_adapter, 'http_get', fetch), mock.patch.object(oa_adapter, 'CARRY', carry):
            jobs = oa_adapter.fetch_meta()
        self.assertEqual([job.title for job in jobs], ['Old', 'New'])
        self.assertEqual(len(read), 2)
        self.assertEqual(jobs[1].locations, ['Bellevue, WA'])

    def test_descriptions_are_published_once(self) -> None:
        job = lambda: [oa_adapter.JobPosting(id='ibm:ibm:1', source='ibm', source_slug='ibm', title='t', apply_url='u', description_html='d')]
        with tempfile.TemporaryDirectory() as directory:
            seen = []
            for _ in range(2):
                argv = ['oa_adapter.py', '--ats', 'ibm', '--full-boards', '--out', f'{directory}/o', '--carry-over', f'{directory}/c']
                with mock.patch('sys.argv', argv), mock.patch.dict(oa_adapter.ADAPTERS, {'ibm': lambda slug: job()}), \
                        mock.patch.object(oa_adapter, 'CARRY', oa_adapter.CarryOver()), \
                        mock.patch.object(oa_adapter, 'FULL_BOARDS', False), \
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    oa_adapter.main()
                seen.append(json.loads(Path(f'{directory}/o').read_text())['description_html'])
        self.assertEqual(seen, ['d', None])


if __name__ == '__main__':
    unittest.main()
