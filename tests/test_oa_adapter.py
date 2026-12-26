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


if __name__ == '__main__':
    unittest.main()
