import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))

import agent_sandbox  # noqa: E402
from agent_sandbox import PASSWORD_PLACEHOLDER, Refused, RoleSandbox  # noqa: E402

# Echoes its argv; `get url` answers from a file so a test can move the page.
FAKE_BROWSER = '''#!/usr/bin/env python3
import pathlib, sys
here = pathlib.Path(__file__).parent
args = sys.argv[1:]
if args[2:] == ['get', 'url']:
    print((here / 'url').read_text())
elif 'screenshot' in args:
    pathlib.Path(args[-1]).write_bytes(b'PNG')
    print('saved', args[-1])
else:
    print(args[2:])
'''


class BrokerTest(unittest.TestCase):
    def setUp(self) -> None:
        # Short path: macOS caps Unix socket paths at 104 bytes.
        self.tmp = tempfile.TemporaryDirectory(dir='/tmp', prefix='oa')
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name).resolve()
        self.root = root
        (root / 'cv.pdf').write_bytes(b'%PDF')
        (root / 'SKILL.md').write_text(f'run {root}/scripts/compose_answer.py')
        (root / 'profile.json').write_text(json.dumps({'resume_pdf': str(root / 'cv.pdf')}))
        (root / 'policy.json').write_text('{}')
        (root / 'fake').write_text(FAKE_BROWSER)
        (root / 'fake').chmod(0o700)

    def sandbox(self, role_id: str = 'workday:acme:1', url: str = 'https://acme.wd5.myworkdayjobs.com/x') -> RoleSandbox:
        (self.root / 'url').write_text(url)
        return RoleSandbox(
            slot='s', session='mine', row={'id': role_id, 'apply_url': url}, repo=self.root,
            skill=self.root / 'SKILL.md', profile=self.root / 'profile.json', policy=self.root / 'policy.json',
            resume=str(self.root / 'cv.pdf'), password='hunter2', root=self.root / 'roles', browser=str(self.root / 'fake'))

    def refused(self, box: RoleSandbox, *argv: str, tool: str = 'agent-browser') -> None:
        with self.assertRaises(Refused, msg=argv):
            box.handle(tool, list(argv))

    def test_ordinary_form_commands_pass_through_on_the_pinned_session(self) -> None:
        box = self.sandbox()
        for argv in (['snapshot', '-i', '--compact'], ['click', '@e1'], ['fill', '@e2', '+1 555'],
                     ['eval', 'document.title'], ['get', 'attr', '@e1', 'disabled'], ['tab', 'list'],
                     ['find', 'role', 'option', 'click', '--name', 'Canada'], ['wait', '--load', 'networkidle']):
            self.assertEqual(box.handle('agent-browser', ['--session', 'mine', *argv])['out'].strip(), str(argv))

    def test_commands_that_reach_past_the_form_are_refused(self) -> None:
        box = self.sandbox()
        for argv in (['cookies'], ['storage', 'local'], ['connect', '9222'], ['batch', 'cookies'], ['state', 'save', 'x'],
                     ['get', 'cdp-url'], ['--session', 'other', 'snapshot'], ['--session=other', 'snapshot'],
                     ['--cdp', '9222', 'snapshot'], ['snapshot', '--profile', 'Default'], ['snapshot', '--cdp=9222'],
                     ['set', 'headers', '{}'], ['download', '@e1', 'x'], ['network', 'requests'], ['-p', 'ios', 'snapshot'],
                     ['clipboard', 'read'], ['auth', 'list']):
            self.refused(box, *argv)

    def test_navigation_stays_on_the_application(self) -> None:
        box = self.sandbox()
        for url in ('https://mail.google.com', 'file:///etc/passwd', 'https://evil.example/', 'javascript:1',
                    'https://myworkdayjobs.com.evil.example/', 'http://127.0.0.1:9222/json'):
            self.refused(box, 'open', url)
            self.refused(box, 'tab', 'new', url)
        self.assertEqual(box.handle('agent-browser', ['open', 'https://acme.wd5.myworkdayjobs.com/y'])['code'], 0)

    def test_only_the_resume_can_be_uploaded(self) -> None:
        box = self.sandbox()
        self.refused(box, 'upload', '#f', '/Users/me/.ssh/id_rsa')
        self.refused(box, 'upload', '#f', 'cv.pdf', '/etc/passwd')
        out = box.handle('agent-browser', ['upload', '#f', str(box.resume_copy)])['out']
        self.assertIn(str(self.root / 'cv.pdf'), out)

    def test_password_is_typed_only_on_workday_and_never_returned(self) -> None:
        box = self.sandbox()
        out = box.handle('agent-browser', ['fill', '@e1', PASSWORD_PLACEHOLDER])['out']
        self.assertNotIn('hunter2', out)
        self.assertIn('[password]', out)
        (self.root / 'url').write_text('https://evil.example/login')
        self.refused(box, 'fill', '@e1', PASSWORD_PLACEHOLDER)

    def test_mail_lookups_are_limited_to_this_role(self) -> None:
        workday = self.sandbox()
        self.refused(workday, 'workday-link', '--tenant', 'other', tool='gmail_imap')
        self.refused(workday, 'workday-link', '--tenant', 'acme', '--address', 'x', tool='gmail_imap')
        self.refused(workday, 'security-code', '--company', 'Acme', tool='gmail_imap')
        greenhouse = self.sandbox('greenhouse:acme:1', 'https://boards.greenhouse.io/acme')
        self.refused(greenhouse, 'workday-link', '--tenant', 'acme', tool='gmail_imap')
        self.refused(greenhouse, 'security-code', tool='gmail_imap')
        self.refused(greenhouse, 'oracle-code', tool='gmail_imap')
        oracle = self.sandbox('oracle:x.oraclecloud.com:1', 'https://x.oraclecloud.com/job/1')
        self.refused(oracle, 'security-code', '--company', 'Acme', tool='gmail_imap')
        self.refused(oracle, 'oracle-code', '--address', 'x', tool='gmail_imap')
        self.refused(oracle, 'eightfold-code', tool='gmail_imap')

    def test_compose_cannot_be_pointed_at_other_files(self) -> None:
        self.refused(self.sandbox(), '--question', 'q', '--profile', '/etc/passwd', tool='compose_answer')

    def test_stand_in_round_trip_and_cleanup(self) -> None:
        with self.sandbox() as box:
            self.assertEqual((box.workdir / 'SKILL.md').read_text(), f'run {box.workdir}/scripts/compose_answer.py')
            self.assertEqual(json.loads((box.workdir / 'config/applicant-profile.json').read_text())['resume_pdf'],
                             str(box.resume_copy))
            tool = str(box.workdir / 'bin' / 'agent-browser')
            ok = subprocess.run([tool, '--session', 'mine', 'click', '@e1'], capture_output=True, text=True, timeout=20)
            self.assertEqual((ok.returncode, ok.stdout.strip()), (0, "['click', '@e1']"))
            no = subprocess.run([tool, 'cookies'], capture_output=True, text=True, timeout=20)
            self.assertEqual(no.returncode, 3)
            self.assertIn('refused by the launcher', no.stderr)
            shot = box.workdir / 'a.png'
            subprocess.run([tool, 'screenshot', str(shot)], capture_output=True, timeout=20, check=True)
            self.assertEqual(shot.read_bytes(), b'PNG')
        self.assertFalse(box.workdir.exists())

    def test_agent_environment_and_settings_hold_no_secret(self) -> None:
        os.environ['SOME_API_KEY'] = 'leak'
        self.addCleanup(os.environ.pop, 'SOME_API_KEY')
        env = agent_sandbox.agent_env(Path('/w'), True)
        self.assertNotIn('SOME_API_KEY', env)
        self.assertEqual(env['OPENAPPLY_WORKDAY_PASSWORD'], PASSWORD_PLACEHOLDER)
        home = self.root / 'home'
        work = home / '.openapply' / 'roles' / 'slot-1'
        for folder in ('Documents', '.ssh', '.openapply/roles/slot-1', '.openapply/roles/slot-2', '.openapply/other'):
            (home / folder).mkdir(parents=True)
        value = agent_sandbox.settings(work, work / 'b.sock', home=home)
        denied = value['permissions']['deny']
        for folder in ('Documents', '.ssh', '.openapply/roles/slot-2', '.openapply/other'):
            self.assertIn(f'Read(/{home / folder}/**)', denied)
        for folder in (work, *work.parents):
            self.assertNotIn(f'Read(/{folder}/**)', denied)
        self.assertIn(str(home), value['sandbox']['filesystem']['denyRead'])
        self.assertFalse(value['sandbox']['allowUnsandboxedCommands'])
        self.assertTrue(value['sandbox']['failIfUnavailable'])
        self.assertEqual(value['sandbox']['network']['allowedDomains'], [])


if __name__ == '__main__':
    unittest.main()
