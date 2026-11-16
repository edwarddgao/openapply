import argparse
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))

import apply  # noqa: E402

LINK_MISSING = 'Blocked - workday_email_link_missing: passwordreset for acme. No email arrived.'


def stamp(days_ago: int) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).strftime('%Y-%m-%dT%H:%M:%SZ')


def record(role_id: str, status: str, detail: str, days_ago: int) -> dict:
    return {'id': role_id, 'status': status, 'detail': detail, 'updated_at': stamp(days_ago)}


def row(role_id: str, company: str, title: str) -> dict:
    return {'id': role_id, 'source': role_id.split(':', 1)[0], 'company_slug': company,
            'title': title, 'apply_url': f'https://example.test/{role_id}'}


def select_args(**overrides) -> argparse.Namespace:
    values = dict(source_cap='', snapshot_date='', retry_status='', only_id='', exclude_company='',
                  include_federal_defense=False, retry_spam=False, retry_workday_link=True, limit=0)
    values.update(overrides)
    return argparse.Namespace(**values)


class WorkdayLinkRetryTest(unittest.TestCase):
    def load(self, records: list[dict]) -> dict:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'status.jsonl'
            path.write_text('\n'.join(json.dumps(item) for item in records) + '\n', encoding='utf-8')
            return apply.load_statuses(path)

    def test_ready_on_a_later_day_only(self) -> None:
        statuses = self.load([record('workday:acme:1', 'blocked', LINK_MISSING, 1),
                              record('workday:acme:2', 'blocked', LINK_MISSING, 0)])
        self.assertTrue(apply.workday_link_retry_ready(statuses['workday:acme:1']))
        self.assertFalse(apply.workday_link_retry_ready(statuses['workday:acme:2']))

    def test_other_blocks_are_not_retried(self) -> None:
        statuses = self.load([record('workday:acme:1', 'blocked', 'Blocked: requires clearance', 3),
                              record('workday:acme:2', 'needs_input', LINK_MISSING, 3)])
        self.assertFalse(apply.workday_link_retry_ready(statuses['workday:acme:1']))
        self.assertFalse(apply.workday_link_retry_ready(statuses['workday:acme:2']))

    def test_stops_after_max_attempts(self) -> None:
        attempts = [record('workday:acme:1', 'blocked', LINK_MISSING, days) for days in (5, 3, 1)]
        self.assertTrue(apply.workday_link_retry_ready(self.load(attempts[:2])['workday:acme:1']))
        self.assertFalse(apply.workday_link_retry_ready(self.load(attempts)['workday:acme:1']))

    def test_selection_queues_retries_behind_first_attempts(self) -> None:
        statuses = self.load([record('workday:acme:1', 'blocked', LINK_MISSING, 2),
                              record('workday:acme:3', 'blocked', 'Blocked: requires clearance', 2)])
        rows = [row('workday:acme:1', 'acme', 'Engineer'), row('workday:beta:2', 'beta', 'Analyst'),
                row('workday:acme:3', 'acme', 'Developer')]
        picked = [item['id'] for item in apply.selected_rows(rows, statuses, select_args())]
        self.assertEqual(picked, ['workday:beta:2', 'workday:acme:1'])
        off = [item['id'] for item in apply.selected_rows(rows, statuses, select_args(retry_workday_link=False))]
        self.assertEqual(off, ['workday:beta:2'])

    def test_a_submitted_role_is_never_retried(self) -> None:
        statuses = self.load([record('workday:acme:1', 'submitted', 'Submitted', 4),
                              record('workday:acme:1', 'blocked', LINK_MISSING, 2)])
        picked = apply.selected_rows([row('workday:acme:1', 'acme', 'Engineer')], statuses, select_args())
        self.assertEqual(picked, [])


if __name__ == '__main__':
    unittest.main()
