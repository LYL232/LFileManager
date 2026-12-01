import unittest

from backend import classify_by_size_and_md5, compute_sync_diff
from base import FileRecord


class SyncDiffTest(unittest.TestCase):
    def test_compute_sync_diff(self):
        local_records = {
            'a.txt': FileRecord('a', '.txt', 10, 1.0),
            'b.txt': FileRecord('b', '.txt', 20, 2.0),
            'c.txt': FileRecord('c', '.txt', 30, 3.0),
        }
        db_records = [
            ('a.txt', FileRecord('a', '.txt', 10, 1.0)),
            ('b.txt', FileRecord('b', '.txt', 999, 2.0)),
            ('d.txt', FileRecord('d', '.txt', 40, 4.0)),
        ]
        path_of = {id(record): path for path, record in db_records}

        diff = compute_sync_diff(
            local_records,
            [record for _, record in db_records],
            lambda record: path_of[id(record)],
        )

        self.assertEqual(diff.local_only, {'c.txt'})
        self.assertEqual(diff.db_only, {'d.txt'})
        self.assertEqual(diff.conflict, ['b.txt'])
        self.assertEqual(diff.matched_count, 1)


class RedundantTest(unittest.TestCase):
    def test_classify_by_size_and_md5(self):
        r1 = FileRecord('a', '.txt', 10, 1.0, md5='m1')
        r2 = FileRecord('b', '.txt', 10, 2.0, md5='m1')
        r3 = FileRecord('c', '.txt', 20, 3.0, md5='m2')

        result = classify_by_size_and_md5({'m1': [r1, r2], 'm2': [r3]})

        self.assertEqual(result[10]['m1'], [r1, r2])
        self.assertEqual(result[20]['m2'], [r3])


if __name__ == '__main__':
    unittest.main()
