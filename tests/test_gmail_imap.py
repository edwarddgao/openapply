import unittest

from scripts import gmail_imap


class IdentityCodeTest(unittest.TestCase):
    def test_reads_the_code_and_ignores_other_numbers(self) -> None:
        found = gmail_imap.IDENTITY_CODE_RE.search(
            'Job 849831. You must confirm your identity using the one-time pass code: 012345 Note: This code will expire in 10 minutes.')
        self.assertEqual(found.group(1), '012345')
        self.assertIsNone(gmail_imap.IDENTITY_CODE_RE.search('This code will expire in 10 minutes. Requisition 1234567'))


if __name__ == '__main__':
    unittest.main()
