import unittest

from scripts.prune_data import plan


class PruneTest(unittest.TestCase):
    def test_keeps_recent_and_unpublished_dates(self) -> None:
        local = {'2026-01-01': {'a', 'b'}, '2026-01-02': {'a', 'b'}, '2026-01-03': {'a'}, '2026-01-04': set(), '2026-01-05': {'a'}}
        published = {'2026-01-01': {'a', 'b', 'c'}, '2026-01-02': {'a'}, '2026-01-05': {'a'}}
        self.assertEqual(plan(local, published, 1), (['2026-01-01'], ['2026-01-02', '2026-01-03', '2026-01-04']))


if __name__ == '__main__':
    unittest.main()
