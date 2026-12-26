import json
import re
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from scripts.gmail_imap import WORKDAY_LINK_RE, search_workday_links
from scripts.overnightctl import LABEL, plist
from scripts.run_overnight import AUTH_FAILURE_PHRASES, OvernightRun, good_previous_partition, has_apply_process, is_auth_failure, jsonl_tail, merge_slug_lines, parse_json_object
import scripts.apply as apply_pipeline


class OvernightHelpersTest(unittest.TestCase):
    def test_parse_json_object_ignores_cli_prefix(self) -> None:
        value = parse_json_object('Using keyring backend: keyring\n{"token_valid": true}\n')
        self.assertTrue(value['token_valid'])

    def test_competing_pipeline_detection_ignores_shell_mentions(self) -> None:
        listing = (
            '123 1 /bin/zsh -lc ps | rg scripts/apply.py\n'
            '456 1 /Library/Frameworks/Python scripts/apply.py --pool fresh\n'
        )
        self.assertFalse(has_apply_process(listing.splitlines()[0]))
        self.assertTrue(has_apply_process(listing.splitlines()[1]))

    def test_jsonl_tail_reads_only_new_records(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'status.jsonl'
            path.write_text(
                '\n'.join(json.dumps({'id': str(index), 'status': 'submitted'}) for index in range(3)) + '\n',
                encoding='utf-8',
            )
            self.assertEqual([row['id'] for row in jsonl_tail(path, 3)], ['2'])

    def test_merge_slug_lines_keeps_local_order_and_appends_upstream_only(self) -> None:
        merged, added = merge_slug_lines('zeta\nalpha\n\nalpha\n', 'alpha\nbeta\n gamma \nzeta\n')
        self.assertEqual(merged, 'zeta\nalpha\nbeta\ngamma\n')
        self.assertEqual(added, 2)
        self.assertEqual(merge_slug_lines('a\n', 'a\n'), ('a\n', 0))

    def test_auth_failure_phrases_match_real_cli_errors(self) -> None:
        self.assertTrue(is_auth_failure('Failed to authenticate: OAuth session expired and could not be refreshed'))
        self.assertTrue(is_auth_failure('Not logged in · Please run /login'))
        self.assertFalse(is_auth_failure('Blocked: the form requires a login we do not have'))
        # run_overnight keeps its own copy so it need not import apply.py.
        self.assertEqual(AUTH_FAILURE_PHRASES, apply_pipeline.AUTH_FAILURE_PHRASES)
        self.assertEqual(is_auth_failure('Not logged in'), apply_pipeline.is_auth_failure('Not logged in'))

    def test_launch_agent_is_scheduled_and_not_run_at_load(self) -> None:
        with tempfile.TemporaryDirectory() as directory:  # no .venv in CI or a git worktree
            python = Path(directory) / '.venv' / 'bin' / 'python'
            python.parent.mkdir(parents=True)
            python.touch()
            value = plist(Path(directory), 5, 0, 200)
        self.assertEqual(value['Label'], LABEL)
        self.assertEqual(value['StartCalendarInterval'], {'Hour': 5, 'Minute': 0})
        self.assertFalse(value['RunAtLoad'])
        self.assertEqual(value['ExitTimeOut'], 60)
        self.assertIn('run_overnight.py', ' '.join(value['ProgramArguments']))
        self.assertNotIn('caffeinate', ' '.join(value['ProgramArguments']))

    def test_pipeline_stop_kills_tracked_subagents(self) -> None:
        process = subprocess.Popen(['/bin/sleep', '30'], start_new_session=True)
        try:
            with apply_pipeline.ACTIVE_SUBAGENTS_LOCK:
                apply_pipeline.ACTIVE_SUBAGENTS.add(process)
            apply_pipeline.request_stop()
            self.assertIsNotNone(process.wait(timeout=2))
        finally:
            with apply_pipeline.ACTIVE_SUBAGENTS_LOCK:
                apply_pipeline.ACTIVE_SUBAGENTS.discard(process)
            apply_pipeline.STOP_EVENT.clear()
            if process.poll() is None:
                process.kill()

    @mock.patch('scripts.apply.time.sleep')
    @mock.patch('scripts.apply.subprocess.run')
    def test_chrome_profile_copy_retries_transient_exit_23(self, run: mock.Mock, sleep: mock.Mock) -> None:
        run.side_effect = [
            subprocess.CompletedProcess(['rsync'], 23, '', 'file vanished'),
            subprocess.CompletedProcess(['rsync'], 0, '', ''),
        ]

        apply_pipeline.copy_chrome_profile(Path('/source'), Path('/destination'))

        self.assertEqual(run.call_count, 2)
        sleep.assert_called_once_with(0.5)

    @mock.patch('scripts.apply.copy_chrome_profile', side_effect=subprocess.CalledProcessError(23, ['rsync']))
    @mock.patch('scripts.apply.shutil.which', return_value='/usr/bin/rsync')
    def test_failed_chrome_profile_copy_cleans_temporary_directory(
        self,
        _which: mock.Mock,
        _copy: mock.Mock,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / 'source'
            (source / 'Default').mkdir(parents=True)
            (source / 'Local State').write_text('{}', encoding='utf-8')
            chrome = root / 'Google Chrome'
            chrome.touch()
            temporary = root / 'temporary-profile'
            args = SimpleNamespace(
                chrome_source_profile=str(source),
                chrome_binary=str(chrome),
                cdp_port=9222,
            )
            with mock.patch('scripts.apply.tempfile.mkdtemp', return_value=str(temporary)):
                with self.assertRaises(subprocess.CalledProcessError):
                    apply_pipeline.start_cdp_chrome(args, 9222)
            self.assertFalse(temporary.exists())

    @mock.patch('scripts.apply.start_cdp_chrome')
    @mock.patch('scripts.apply.selected_rows', return_value=[{'id': 'ashby:x', 'company_slug': 'x'}])
    @mock.patch('scripts.apply.load_statuses', return_value={})
    @mock.patch('scripts.apply.load_latest', return_value={'date': '2026-10-24', 'fresh': 'f.csv', 'backlog': 'b.csv'})
    @mock.patch('scripts.apply.read_rows', return_value=[])
    @mock.patch('scripts.apply.validate_json_file')
    @mock.patch('scripts.apply.shutil.which', return_value='/usr/bin/true')
    def test_apply_past_stop_at_launches_no_chrome(self, *mocks: mock.Mock) -> None:
        start_cdp_chrome = mocks[-1]
        argv = ['apply.py', '--cdp-profile', '--prepare-browser', '--parallel', '4',
                '--stop-at', '2026-10-24T08:00:00-04:00']
        with mock.patch('sys.argv', argv), mock.patch('scripts.apply.repo_path', side_effect=lambda _repo, p: Path(p)):
            apply_pipeline.main()
        start_cdp_chrome.assert_not_called()

    def test_workday_link_matches_myworkdaysite_tenants(self) -> None:
        links = {
            'https://wd1.myworkdaysite.com/recruiting/snapchat/snap/passwordreset/tok/?redirect=x': ('snapchat', 'passwordreset'),
            'https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite/activate/tok/': ('nvidia', 'activate'),
        }
        for link, expected in links.items():
            match = WORKDAY_LINK_RE.search(link)
            self.assertEqual((match.group(1) or match.group(2), match.group(3)), expected)

    def test_workday_links_found_in_all_mail_by_subject_for_any_sender(self) -> None:
        def mail(sender: str, subject: str, tenant: str, kind: str, token: str, minutes_ago: int) -> bytes:
            message = EmailMessage()
            message['From'], message['Subject'] = sender, subject
            message['Date'] = format_datetime(datetime.now(timezone.utc) - timedelta(minutes=minutes_ago))
            message.set_content(f'https://{tenant}.wd5.myworkdayjobs.com/Careers/{kind}/{token}/')
            return message.as_bytes()

        verify, reset = 'Verify your candidate account', 'Reset your password'
        mails = {
            b'1': mail('x@otp.workday.com', verify, 'aoins', 'activate', 'stale', 60),
            b'2': mail('careers@aoins.com', verify, 'aoins', 'activate', 'fresh', 2),
            b'3': mail('x@otp.workday.com', verify, 'copeland', 'activate', 'other', 1),
            b'4': mail('careers@group1001.com', reset, 'group1001wd', 'passwordreset', 'reset', 1),
        }
        queries = []

        def search(_charset: None, _key: str, query: str) -> tuple:
            queries.append(query)
            phrases = [set(p.split()) for p in re.findall(r'subject:\(([^)]*)\)', query)]
            hits = [uid for uid, raw in mails.items()
                    if any(p <= set(raw.decode().split('Subject: ')[1].splitlines()[0].lower().split())
                           for p in phrases)]
            return 'OK', [b' '.join(hits)]

        client = mock.Mock()
        client.search.side_effect = search
        client.fetch.side_effect = lambda uid, _parts: ('OK', [(b'', mails[uid])])

        found = search_workday_links(client, 'aoins', 'activate', 15)
        self.assertEqual([item['link'].split('/')[-2] for item in found], ['fresh'])
        found = search_workday_links(client, 'group1001wd', 'passwordreset', 15)
        self.assertEqual([item['link'].split('/')[-2] for item in found], ['reset'])
        self.assertEqual(search_workday_links(client, 'kenvue', 'activate', 15), [])

        client.select.assert_called_with('"[Gmail]/All Mail"', readonly=True)
        for query in queries:
            self.assertNotRegex(query, r'from:|in:|label:')


    def test_failed_source_falls_back_to_last_good_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            for date, size in (('2026-10-16', 1000), ('2026-10-17', 40), ('2026-10-18', 30)):
                for source in ('workday', 'ashby'):
                    part = repo / 'data' / f'date={date}' / f'source={source}'
                    part.mkdir(parents=True)
                    (part / 'part-0.parquet').write_bytes(b'x' * (size if source == 'workday' else 500))
            run_dir = repo / 'run'
            run_dir.mkdir()
            (run_dir / 'refresh_stats.json').write_text(json.dumps({
                'workday': {'tenants_ok': 300, 'tenants_err': 5300, 'jobs': 900},
                'ashby': {'tenants_ok': 4200, 'tenants_err': 1100, 'jobs': 65000},
            }), encoding='utf-8')
            run = SimpleNamespace(repo=repo, run_dir=run_dir, date='2026-10-18', summary={}, save_summary=lambda: None)
            with tempfile.TemporaryFile('w+') as log:
                OvernightRun.fall_back_failed_sources(run, log)
            today = repo / 'data' / 'date=2026-10-18'
            self.assertEqual((today / 'source=workday' / 'part-0.parquet').stat().st_size, 1000)
            self.assertEqual((today / 'source=ashby' / 'part-0.parquet').stat().st_size, 500)
            self.assertEqual([note['used_date'] for note in run.summary['source_fallbacks']], ['2026-10-16'])
            self.assertIsNone(good_previous_partition(repo / 'data', 'workday', '2026-10-16'))

    def test_run_command_kills_a_hung_optional_stage(self):
        # 2026-11-14: the Gmail IMAP check hung for 2.5 days and blocked later nights.
        with tempfile.TemporaryDirectory() as directory:
            run = SimpleNamespace(repo=Path(directory), env=None, summary={'stages': []},
                                  save_summary=lambda: None, last_return_code=None)
            with tempfile.TemporaryFile('w+') as log:
                OvernightRun.run_command(
                    run, 'hang', ['/bin/sleep', '30'], log,
                    capture=True, optional=True, timeout=1,
                )
                log.seek(0)
                self.assertIn('timed out after 1s', log.read())
            self.assertEqual(run.summary['stages'][0]['status'], 'degraded')


if __name__ == '__main__':
    unittest.main()
