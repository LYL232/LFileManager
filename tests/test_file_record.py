import unittest

from base import FileRecord
from error import DataError


class FileRecordTest(unittest.TestCase):
    def test_basic_fields(self):
        record = FileRecord(name='a', suffix='.txt', size=5, modified_time=1.5, md5='abc')
        self.assertEqual(record.full_name, 'a.txt')
        self.assertEqual(record.name, 'a')
        self.assertEqual(record.suffix, '.txt')
        self.assertEqual(record.size, 5)
        self.assertEqual(record.modified_time, 1.5)
        self.assertEqual(record.md5, 'abc')

    def test_default_md5(self):
        record = FileRecord('a', '.txt', 5, 1.5)
        self.assertEqual(record.md5, FileRecord.EMPTY_MD5)

    def test_copy_is_independent(self):
        record = FileRecord('a', '.txt', 5, 1.5, md5='abc', file_record_id=7)
        copied = record.copy
        self.assertEqual(copied.file_record_id, 7)
        self.assertEqual(copied.full_name, 'a.txt')
        copied.children_id['x'] = 1
        self.assertEqual(record.children_id, {})

    def test_validation(self):
        with self.assertRaises(DataError):
            FileRecord('a', '.txt', -1, 1.5)
        with self.assertRaises(DataError):
            FileRecord('a', '.txt', 5, 1)
        with self.assertRaises(DataError):
            FileRecord('a\\b', '.txt', 5, 1.5)
        with self.assertRaises(DataError):
            FileRecord('a', '/b', 5, 1.5)

    def test_format_path(self):
        self.assertEqual(
            FileRecord.format_path('/a/b/c.txt'),
            ('/a/b/', 'c', '.txt'),
        )

    def test_format_path_rejects_relative(self):
        with self.assertRaises(DataError):
            FileRecord.format_path('/a/../b.txt')


if __name__ == '__main__':
    unittest.main()
