import unittest
import os
import tempfile

from backend import classify_by_size_and_md5, compute_sync_diff
from backend.application import FileManagerApp
from base import FileRecord
from database import BruteDatabase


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


class ApplicationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_root = os.path.join(self.tmp.name, 'db')
        self.db = BruteDatabase(self.db_root, logger=lambda msg: None)
        self.db.initialize_database()
        self.app = FileManagerApp(self.db)

    def test_create_repository_persists(self):
        self.app.create_repository('repo1', 'desc-one')
        reloaded = BruteDatabase(self.db_root, logger=lambda msg: None)
        self.assertEqual([repo.name for repo in reloaded.repositories()], ['repo1'])

    def test_safe_delete_file_records_classification(self):
        self.app.create_repository('repo1', 'desc-one')
        self.db.new_file_records('repo1', [
            ('/a.txt', FileRecord('a', '.txt', 10, 1.0, md5='m' * 32)),
            ('/b.txt', FileRecord('b', '.txt', 10, 2.0, md5='m' * 32)),
            ('/c.txt', FileRecord('c', '.txt', 10, 3.0, md5='m' * 32)),
        ])
        records = self.db.repository_file_records('repo1')
        safe, unsafe = self.app.safe_delete_file_records(records[:2])
        self.assertEqual(len(safe), 2)
        self.assertEqual(unsafe, [])

        safe, unsafe = self.app.safe_delete_file_records(records)
        self.assertEqual(safe, [])
        self.assertEqual(len(unsafe), 3)

    def test_query_redundant_dedup_flow(self):
        class FakeCallbacks:
            def __init__(self, confirms, choices):
                self.confirms = list(confirms)
                self.choices = list(choices)

            def confirm(self, message):
                return self.confirms.pop(0) if self.confirms else False

            def choose(self, prompt, options):
                return self.choices.pop(0) if self.choices else ''

            def notify(self, message):
                pass

            def progress(self, done, total):
                return True

        self.app.create_repository('repo1', 'desc-one')
        self.db.new_file_records('repo1', [
            ('/a.txt', FileRecord('a', '.txt', 10, 1.0, md5='m' * 32)),
            ('/b.txt', FileRecord('b', '.txt', 10, 2.0, md5='m' * 32)),
        ])
        app = FileManagerApp(self.db, FakeCallbacks(confirms=[True], choices=['a', '0']))
        app.query_redundant()
        paths = {self.db.file_record_path(record)
                 for record in self.db.repository_file_records('repo1')}
        self.assertEqual(paths, {'a.txt'})


if __name__ == '__main__':
    unittest.main()
