import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))

import replies  # noqa: E402


def role(role_id: str, company: str, title: str, at: str = '2026-11-01T00:00:00Z') -> dict:
    return {'id': role_id, 'company_slug': company, 'title': title, 'updated_at': at, 'status': 'submitted'}


class ClassifyTest(unittest.TestCase):
    def test_kinds(self) -> None:
        reject = 'Unfortunately, we have decided to move forward with other candidates.'
        cases = [
            ('Invitation to interview at Acme', '', 'interview'),
            ('Please provide your interview availability - Acme', '', 'interview'),
            ('Your interview with Acme', reject, 'rejected'),
            ('Acme invites you to take an assessment', '', 'assessment'),
            ('Thank you for applying to Acme!', 'If there is a fit we would be happy to schedule a call.', 'acknowledged'),
            ('Thank you for your interest in Acme', reject, 'rejected'),
            ('Acme application update', 'Please book a time: calendly.com/x', 'interview'),
            ('Security code for your application to Acme', '', 'other'),
            ('How was your interview experience?', '', 'other'),
        ]
        for subject, body, kind in cases:
            self.assertEqual(replies.classify(subject, body), kind, subject)


class MatcherTest(unittest.TestCase):
    def setUp(self) -> None:
        self.matcher = replies.Matcher([
            role('workday:humana:1', 'humana/wd5/ext', 'Data Engineer'),
            role('workday:humana:2', 'humana/wd5/ext', 'Software Engineer'),
            role('workday:milwaukeetool:1', 'milwaukeetool/wd1/x', 'Engineer'),
            role('greenhouse:system:1', 'system', 'Scientist'),
            role('greenhouse:box:1', 'box', 'Engineer'),
        ])

    def match(self, sender: str, subject: str, at: str = '2026-12-01T00:00:00Z') -> str | None:
        found = self.matcher.match(sender, subject, at)
        return found and found['id']

    def test_matches_by_sender_then_by_name_in_text(self) -> None:
        self.assertEqual(self.match('Workday <humana@myworkday.com>', 'Update: Data Engineer'), 'workday:humana:1')
        self.assertEqual(self.match('Olivia from Milwaukee Tool <x@paradox.ai>', 'Interview Request'), 'workday:milwaukeetool:1')
        self.assertEqual(self.match('no-reply@greenhouse-mail.io', 'Thank you for applying to Humana'), 'workday:humana:1')
        self.assertEqual(self.match('Box <a@box.com>', 'Hello'), 'greenhouse:box:1')

    def test_does_not_guess(self) -> None:
        self.assertIsNone(self.match('Cleveland Clinic Health System <n@modernhire.com>', 'Interview'))
        self.assertIsNone(self.match('x@greenhouse-mail.io', 'Thinking outside the box'))
        self.assertIsNone(self.match('humana@myworkday.com', 'Hi', at='2026-10-01T00:00:00Z'))   # before applying


if __name__ == '__main__':
    unittest.main()
