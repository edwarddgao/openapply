#!/usr/bin/env python3
"""Run a role agent with no network, no credentials and no view of the home folder.

A role agent reads pages written by strangers, so anything it can reach, a hostile
posting can try to reach. Two layers keep that small:

1. Claude Code's Bash sandbox (settings() below). The agent's shell and Read tool see
   only a per-role work folder holding copies of the skill, profile, policy and resume.
   No network, Keychain, repo, Chrome data or agent-browser sockets.
2. A broker thread in the launcher, reached over one Unix socket. The work folder has
   stand-ins for `agent-browser`, `scripts/gmail_imap.py` and `scripts/compose_answer.py`
   that forward to it. It pins the browser session, refuses commands that expose
   cookies, files or other browsers, uploads only the resume, and types the Workday
   password itself: the agent only ever holds a placeholder.

Not covered: the agent still drives a signed-in Chrome profile and can run JavaScript in
the page it is on. start_cdp_chrome blocks the most sensitive sites in that Chrome
(BLOCKED_BROWSER_HOSTS), but this is not a virtual machine.
"""
from __future__ import annotations

import base64
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import urllib.parse
from pathlib import Path
from typing import Any

ROLES_ROOT = Path.home() / '.openapply' / 'roles'
PASSWORD_ENV = 'OPENAPPLY_WORKDAY_PASSWORD'
PASSWORD_PLACEHOLDER = 'openapply-workday-password-placeholder'
MAX_REQUEST = 4 * 1024 * 1024
COMMAND_TIMEOUT = 300

# Sites the copied, signed-in Chrome profile must never open during a run. Exact hosts:
# www.google.com and accounts.google.com stay reachable because reCAPTCHA scoring and
# the signed-in session depend on them.
BLOCKED_BROWSER_HOSTS = (
    'mail.google.com', 'drive.google.com', 'docs.google.com', 'calendar.google.com',
    'contacts.google.com', 'photos.google.com', 'keep.google.com', 'chat.google.com',
    'myaccount.google.com', 'passwords.google.com', 'takeout.google.com', 'pay.google.com',
    'console.cloud.google.com', 'gemini.google.com',
    'github.com', 'gitlab.com', 'huggingface.co', 'www.linkedin.com',
    'x.com', 'twitter.com', 'www.facebook.com', 'www.instagram.com', 'www.reddit.com',
    'discord.com', 'app.slack.com', 'www.notion.so', 'www.dropbox.com', 'www.icloud.com',
    'outlook.live.com', 'outlook.office.com', 'claude.ai', 'chatgpt.com',
    'platform.openai.com', 'console.anthropic.com', 'dash.cloudflare.com',
    'console.aws.amazon.com', 'www.amazon.com', 'www.paypal.com', 'dashboard.stripe.com',
)
ATS_DOMAINS = ('greenhouse.io', 'lever.co', 'ashbyhq.com', 'rippling.com', 'gem.com',
               'myworkdayjobs.com', 'myworkdaysite.com', 'smartrecruiters.com', 'workable.com')
WORKDAY_DOMAINS = ('myworkdayjobs.com', 'myworkdaysite.com')
# Tools that ask something outside the sandbox to act; already refused, hidden as well.
HIDDEN_BINARIES = ('/bin/launchctl', '/usr/bin/osascript', '/usr/bin/open', '/usr/bin/security',
                   '/usr/bin/crontab', '/usr/bin/at')

BROWSER_COMMANDS = {
    'snapshot', 'eval', 'click', 'dblclick', 'fill', 'type', 'press', 'keyboard', 'hover', 'focus',
    'check', 'uncheck', 'select', 'upload', 'scroll', 'scrollintoview', 'wait', 'screenshot', 'get',
    'is', 'find', 'mouse', 'back', 'forward', 'reload', 'open', 'tab', 'dialog', 'frame', 'console',
    'errors', 'set', 'close',
}
# agent-browser reads global flags (--cdp, --profile, --state, ...) anywhere in its argv,
# so every flag not listed here is refused, wherever it appears.
BROWSER_FLAGS = {
    '-i', '--interactive', '-c', '--compact', '-d', '--depth', '-s', '--selector', '--json',
    '--load', '--text', '--fn', '--url', '--name', '--exact', '--timeout', '--stdin', '-b',
    '--base64', '--annotate', '--clear', '--full', '--help',
}
FLAG_RE = re.compile(r'^(--[A-Za-z]|-[A-Za-z])')
SUBJECTS = {
    'get': {'text', 'html', 'value', 'attr', 'title', 'url', 'count', 'box', 'styles'},
    'set': {'viewport'},
}

CLIENT = '''#!/usr/bin/env python3
"""Stand-in for {tool}: forwards to the launcher's broker (see scripts/agent_sandbox.py)."""
import base64, json, socket, sys
stdin = ''
if any(a in ('--stdin', '-') for a in sys.argv[1:]):
    stdin = sys.stdin.read()
s = socket.socket(socket.AF_UNIX)
s.connect({sock!r})
s.sendall(json.dumps({{'tool': {tool!r}, 'argv': sys.argv[1:], 'stdin': stdin}}).encode())
s.shutdown(socket.SHUT_WR)
data = b''
while chunk := s.recv(65536):
    data += chunk
r = json.loads(data)
for path, body in r.get('files', {{}}).items():
    with open(path, 'wb') as f:
        f.write(base64.b64decode(body))
sys.stdout.write(r.get('out', ''))
sys.stdout.flush()
sys.stderr.write(r.get('err', ''))
sys.exit(r.get('code', 1))
'''


class Refused(Exception):
    """The request is outside what a role agent may do."""


def host_of(url: str) -> str:
    parts = urllib.parse.urlsplit(url)
    return (parts.hostname or '').lower() if parts.scheme in ('http', 'https') else ''


def in_domain(host: str, domains: tuple[str, ...] | set[str]) -> bool:
    return any(host == domain or host.endswith('.' + domain) for domain in domains)


def site_of(host: str) -> str:
    """Registrable domain, near enough: example.com, example.co.uk."""
    labels = host.split('.')
    keep = 3 if len(labels) > 2 and len(labels[-1]) == 2 and len(labels[-2]) <= 3 else 2
    return '.'.join(labels[-keep:])


def resolver_rules() -> str:
    return ', '.join(f'MAP {host} ~NOTFOUND' for host in BLOCKED_BROWSER_HOSTS)


def settings(workdir: Path, sock: Path, browser_binary: str = '', home: Path | None = None) -> dict[str, Any]:
    """Claude Code settings for one role.

    permissions.blockReadsOutsideWorkingDirectories would say this in one line, but it also
    refuses shell commands whose arguments it cannot resolve, such as most
    `agent-browser --session $S eval "...=>(...)"` calls (2026-12-26). So the same limit is
    spelled out: OS-level read denials for the shell, Read rules for the Read tool.
    """
    home = (home or Path.home()).resolve()
    # Chrome profile copies (start_cdp_chrome) live in the per-user temp folder.
    temp = Path(tempfile.gettempdir()).resolve()
    hidden = list(HIDDEN_BINARIES) + ([browser_binary] if browser_binary else [])
    ours = workdir.resolve()
    # A deny rule beats any allow rule, so rather than denying home and allowing the work
    # folder, deny everything beside each folder on the path down to it.
    private = [temp]
    for folder in ours.parents:
        if folder.is_dir() and (folder == home or home in folder.parents):
            private += [entry for entry in folder.iterdir() if entry != ours and entry not in ours.parents]
    return {
        'autoMemoryEnabled': False,
        'permissions': {
            'allow': ['Bash', 'Read'],
            'deny': [rule for path in sorted(set(private)) for rule in (f'Read(/{path})', f'Read(/{path}/**)')],
        },
        'sandbox': {
            'enabled': True,
            'failIfUnavailable': True,
            'allowUnsandboxedCommands': False,
            'autoAllowBashIfSandboxed': True,
            'filesystem': {
                'denyRead': [str(home), str(temp), *hidden],
                # Claude Code sources its shell snapshot before each command.
                'allowRead': [str(ours), str(home / '.claude' / 'shell-snapshots')],
            },
            'network': {'strictAllowlist': True, 'allowedDomains': [], 'allowUnixSockets': [str(sock)]},
            'credentials': {'envVars': [
                {'name': name, 'mode': 'deny'} for name in ('CLAUDE_CODE_OAUTH_TOKEN', 'ANTHROPIC_API_KEY')]},
        },
    }


def agent_env(workdir: Path, workday: bool) -> dict[str, str]:
    """The launcher's environment without anything secret-looking, stand-ins first on PATH."""
    keep_for_login = {'CLAUDE_CODE_OAUTH_TOKEN', 'ANTHROPIC_API_KEY'}
    env = {name: value for name, value in os.environ.items()
           if name in keep_for_login or not re.search(r'(?i)token|secret|password|passwd|api_?key|credential', name)}
    env['PATH'] = f'{workdir / "bin"}:{env.get("PATH", "/usr/bin:/bin")}'
    if workday:
        env[PASSWORD_ENV] = PASSWORD_PLACEHOLDER
    return env


class RoleSandbox:
    """Work folder plus broker for one role. Use as a context manager."""

    def __init__(self, *, slot: str, session: str, row: dict[str, str], repo: Path, skill: Path,
                 profile: Path, policy: Path, resume: str, password: str = '', gmail: bool = True,
                 root: Path = ROLES_ROOT, browser: str = 'agent-browser'):
        self.workdir = root / slot
        self.sock_path = self.workdir / 'b.sock'
        self.session, self.row, self.repo = session, row, repo
        self.skill, self.profile, self.policy, self.resume = skill, profile, policy, resume
        self.password, self.gmail, self.browser = password, gmail, browser
        self.workday = row.get('id', '').startswith('workday:')
        self.tenant = row.get('id', '').split(':')[1].split('/')[0].lower() if self.workday else ''
        self.link_hosts: set[str] = set()
        self.server: socket.socket | None = None

    # -- lifecycle -------------------------------------------------------------
    def __enter__(self) -> 'RoleSandbox':
        self.workdir.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        shutil.rmtree(self.workdir, ignore_errors=True)
        self.workdir.mkdir(mode=0o700)
        for name in ('bin', 'scripts', 'config/resume'):
            (self.workdir / name).mkdir(parents=True)
        self._copy_text(self.skill, 'SKILL.md')
        self._copy_text(self.profile, 'config/applicant-profile.json')
        self._copy_text(self.policy, 'config/application-policy.json')
        if self.resume and Path(self.resume).is_file():
            shutil.copy2(self.resume, self.resume_copy)
        for tool, target in (('agent-browser', 'bin/agent-browser'),
                             ('gmail_imap', 'scripts/gmail_imap.py'),
                             ('compose_answer', 'scripts/compose_answer.py')):
            path = self.workdir / target
            path.write_text(CLIENT.format(tool=tool, sock=str(self.sock_path)), encoding='utf-8')
            path.chmod(0o700)
        self.server = socket.socket(socket.AF_UNIX)
        self.server.bind(str(self.sock_path))
        self.server.listen(16)
        threading.Thread(target=self._serve, daemon=True).start()
        return self

    def __exit__(self, *_exc: object) -> None:
        if self.server is not None:
            try:
                self.server.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self.server.close()
        shutil.rmtree(self.workdir, ignore_errors=True)

    @property
    def resume_copy(self) -> Path:
        return self.workdir / 'config' / 'resume' / (Path(self.resume).name or 'resume.pdf')

    def _copy_text(self, source: Path, target: str) -> None:
        text = source.read_text(encoding='utf-8')
        if self.resume:
            text = text.replace(self.resume, '\0resume\0')
        text = text.replace(f'{self.repo}/skills/job-applications/', f'{self.workdir}/')
        text = text.replace(str(self.repo), str(self.workdir)).replace('\0resume\0', str(self.resume_copy))
        (self.workdir / target).write_text(text, encoding='utf-8')

    # -- broker ----------------------------------------------------------------
    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self._answer, args=(connection,), daemon=True).start()

    def _answer(self, connection: socket.socket) -> None:
        with connection:
            try:
                data = b''
                while chunk := connection.recv(65536):
                    data += chunk
                    if len(data) > MAX_REQUEST:
                        raise Refused('request too large')
                request = json.loads(data)
                argv = [str(arg) for arg in request.get('argv', [])]
                reply = self.handle(str(request.get('tool')), argv, str(request.get('stdin', '')))
            except Refused as exc:
                reply = {'code': 3, 'err': f'refused by the launcher: {exc}\n'}
            except subprocess.TimeoutExpired:
                reply = {'code': 124, 'err': 'command timed out\n'}
            except Exception as exc:  # noqa: BLE001 - the agent must always get an answer
                reply = {'code': 1, 'err': f'broker error: {type(exc).__name__}: {exc}\n'}
            try:
                connection.sendall(json.dumps(reply).encode())
            except OSError:
                pass

    def handle(self, tool: str, argv: list[str], stdin: str = '') -> dict[str, Any]:
        if tool == 'agent-browser':
            return self._browser(argv, stdin)
        if tool == 'gmail_imap':
            return self._gmail(argv)
        if tool == 'compose_answer':
            return self._compose(argv)
        raise Refused(f'unknown tool {tool!r}')

    def _run(self, command: list[str], stdin: str = '', timeout: int = COMMAND_TIMEOUT) -> dict[str, Any]:
        done = subprocess.run(command, cwd=self.repo, input=stdin, capture_output=True, text=True,
                              errors='replace', timeout=timeout)
        return {'code': done.returncode, 'out': self._redact(done.stdout), 'err': self._redact(done.stderr)}

    def _redact(self, text: str) -> str:
        return text.replace(self.password, '[password]') if self.password else text

    def _agent_browser(self, argv: list[str], stdin: str = '') -> dict[str, Any]:
        return self._run([self.browser, '--session', self.session, *argv], stdin)

    def current_host(self) -> str:
        return host_of(self._agent_browser(['get', 'url'])['out'].strip())

    def check_url(self, url: str) -> None:
        host = host_of(url)
        allowed = {site_of(host_of(self.row.get('apply_url', '')))} | self.link_hosts
        if not host or host in BLOCKED_BROWSER_HOSTS:
            raise Refused(f'opening {url!r}')
        if in_domain(host, ATS_DOMAINS) or site_of(host) in allowed or site_of(host) == site_of(self.current_host()):
            return
        raise Refused(f'opening {host}: not the application site')

    def _browser(self, argv: list[str], stdin: str) -> dict[str, Any]:
        args: list[str] = []
        rest = iter(argv)
        for arg in rest:
            if arg == '--session' or arg.startswith('--session='):
                name = arg.partition('=')[2] or next(rest, '')
                if name != self.session:
                    raise Refused(f'browser session {name!r}; use {self.session}')
                continue
            if FLAG_RE.match(arg) and arg not in BROWSER_FLAGS:
                raise Refused(f'browser option {arg}')
            args.append(arg)
        command = next((arg for arg in args if not FLAG_RE.match(arg)), '')
        if not command:
            return self._run([self.browser, '--help'])
        if command not in BROWSER_COMMANDS:
            raise Refused(f'browser command {command!r}')
        operands = args[args.index(command) + 1:]
        plain = [arg for arg in operands if not FLAG_RE.match(arg)]
        if command in SUBJECTS and (not plain or plain[0] not in SUBJECTS[command]):
            raise Refused(f'browser command {command} {plain[0] if plain else ""}')
        if command == 'close':
            return {'code': 0, 'out': 'the launcher closes this session\n'}
        if command == 'open':
            if len(plain) != 1:
                raise Refused('open takes one URL')
            self.check_url(plain[0])
        if command == 'tab' and plain[:1] == ['new'] and len(plain) > 1:
            self.check_url(plain[1])
        if command == 'upload':
            if len(plain) != 2 or Path(plain[1]).name != Path(self.resume).name:
                raise Refused(f'uploading anything but {self.resume_copy}')
            args = ['upload', plain[0], self.resume]
        if command == 'screenshot':
            return self._screenshot(args, plain)
        if command in ('fill', 'type', 'keyboard') and any(PASSWORD_PLACEHOLDER in arg for arg in args):
            if not (self.password and self.workday and in_domain(self.current_host(), WORKDAY_DOMAINS)):
                raise Refused('the Workday password anywhere but a Workday page')
            args = [arg.replace(PASSWORD_PLACEHOLDER, self.password) for arg in args]
        return self._agent_browser(args, stdin)

    def _screenshot(self, args: list[str], plain: list[str]) -> dict[str, Any]:
        """Shoot to a private file and send the bytes back: the sandboxed side writes them,
        so a planted symlink in the work folder cannot redirect the launcher's write."""
        images = [arg for arg in plain if arg.lower().endswith(('.png', '.jpg', '.jpeg'))]
        target = images[-1] if images else 'screenshot.png'
        with tempfile.TemporaryDirectory(prefix='oa_shot_') as folder:
            shot = Path(folder) / ('shot' + Path(target).suffix)
            reply = self._agent_browser([arg for arg in args if arg not in images] + [str(shot)])
            if shot.exists():
                reply['files'] = {target: base64.b64encode(shot.read_bytes()).decode()}
                reply['out'] = reply['out'].replace(str(shot), target)
        return reply

    @staticmethod
    def _options(argv: list[str], allowed: set[str]) -> dict[str, str]:
        options: dict[str, str] = {}
        rest = iter(argv)
        for arg in rest:
            name, equals, value = arg.partition('=')
            if name not in allowed:
                raise Refused(f'option {arg[:60]!r}; allowed: {", ".join(sorted(allowed))}')
            options[name] = value if equals else next(rest, '')
        return options

    def _gmail(self, argv: list[str]) -> dict[str, Any]:
        if not self.gmail:
            raise Refused('Gmail is unavailable this run')
        command, rest = (argv[0], argv[1:]) if argv else ('', [])
        script = [sys.executable, str(self.repo / 'scripts' / 'gmail_imap.py'), command]
        ats = self.row.get('id', '').split(':')[0]
        emails_code = ats in ('oracle', 'eightfold')
        if emails_code and command == f'{ats}-code':
            options = self._options(rest, {'--wait'})
        elif command == 'security-code' and not self.workday and not emails_code:
            options = self._options(rest, {'--company', '--wait'})
            if not options.get('--company', '').strip():
                raise Refused('security-code needs --company')
        elif command == 'workday-link' and self.workday:
            options = self._options(rest, {'--tenant', '--kind', '--wait'})
            if options.get('--tenant', '').lower() != self.tenant:
                raise Refused(f'mail for another tenant; this role is {self.tenant}')
        else:
            raise Refused(f'mail command {command!r} for this role')
        wait = min(int(options.get('--wait') or 120), 240)
        flags = [part for name, value in options.items() if name != '--wait' for part in (name, value)]
        reply = self._run(script + flags + ['--wait', str(wait)])
        for link in re.findall(r'"link": "([^"]+)"', reply['out']):
            self.link_hosts.add(site_of(host_of(link)))
        return reply

    def _compose(self, argv: list[str]) -> dict[str, Any]:
        options = self._options(argv, {'--question', '--company', '--title', '--context', '--max-words'})
        flags = [f'{name}={value}' for name, value in options.items()]
        return self._run([sys.executable, str(self.repo / 'scripts' / 'compose_answer.py'),
                          f'--profile={self.profile}', f'--policy={self.policy}', *flags])
