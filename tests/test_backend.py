import contextlib
import io
import json
import os
import tempfile
import unittest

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
        with contextlib.redirect_stdout(io.StringIO()):
            self.db.initialize_database()
        self.app = FileManagerApp(self.db)

    def test_create_repository_persists(self):
        self.app.create_repository('repo1', 'desc-one')
        reloaded = BruteDatabase(self.db_root, logger=lambda msg: None)
        self.assertEqual([repo.name for repo in reloaded.repositories()], ['repo1'])

    def test_dump_into_existing_empty_dir(self):
        self.app.create_repository('repo1', 'desc-one')
        dump_dir = os.path.join(self.tmp.name, 'dump')
        os.makedirs(dump_dir)
        self.app.dump_database(dump_dir)
        self.assertTrue(os.path.exists(os.path.join(dump_dir, 'repositories.jsonl')))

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

    def test_delete_file_records_expands_move_chain(self):
        self.app.create_repository('repo1', 'desc-one')
        self.db.new_file_records('repo1', [
            ('/a.txt', FileRecord('a', '.txt', 10, 1.0)),
            ('/b.txt', FileRecord('b', '.txt', 10, 2.0)),
            ('/c.txt', FileRecord('c', '.txt', 10, 3.0)),
        ])
        ids = {self.db.file_record_path(record): record.file_record_id
               for record in self.db.repository_file_records('repo1')}
        self.db.new_file_move(ids['a.txt'], ids['b.txt'], True)
        self.db.new_file_move(ids['b.txt'], ids['c.txt'], False)

        a_record = next(record for record in self.db.repository_file_records('repo1')
                        if self.db.file_record_path(record) == 'a.txt')
        self.assertEqual(self.app.delete_file_records([a_record]), 3)
        self.assertEqual(self.db.repository_file_records('repo1'), [])
        self.assertEqual(self.db.file_moves(), {})

    def test_compute_sync_plan_moves_to_apply(self):
        self.app.create_repository('repo1', 'desc-one')
        self.db.new_file_records('repo1', [
            ('/old/name.txt', FileRecord('name', '.txt', 10, 1.0)),
            ('/new/name.txt', FileRecord('name', '.txt', 10, 2.0)),
        ])
        ids = {self.db.file_record_path(record): record.file_record_id
               for record in self.db.repository_file_records('repo1')}
        self.db.new_file_move(ids['old/name.txt'], ids['new/name.txt'], True)

        instance_path = os.path.join(self.tmp.name, 'inst')
        os.makedirs(os.path.join(instance_path, 'old'))
        with open(os.path.join(instance_path, 'old', 'name.txt'), 'wb') as file:
            file.write(b'1234567890')
        os.makedirs(os.path.join(instance_path, '.lyl232fm'))
        with open(os.path.join(instance_path, '.lyl232fm', 'info'), 'w', encoding='utf-8') as file:
            json.dump({'repository': 'repo1', 'instance_name': 'inst'}, file)
        self.db.new_repository_instance('repo1', 'inst', instance_path)

        plan = self.app.compute_sync_plan(instance_path, 'repo1', 'inst')
        self.assertEqual(len(plan.moves_to_apply), 1)
        move = plan.moves_to_apply[0]
        self.assertEqual(move.source_path, '/old/name.txt')
        self.assertEqual(move.target_path, '/new/name.txt')
        self.assertTrue(move.confirmed)
        self.assertEqual(plan.local_only, set())
        self.assertEqual(plan.db_only, set())


class EmptyDirsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_root = os.path.join(self.tmp.name, 'db')
        self.db = BruteDatabase(self.db_root, logger=lambda msg: None)
        with contextlib.redirect_stdout(io.StringIO()):
            self.db.initialize_database()
        self.app = FileManagerApp(self.db)
        self.base = os.path.join(self.tmp.name, 'instance')
        os.makedirs(os.path.join(self.base, 'a', 'b'))
        os.makedirs(os.path.join(self.base, '.lyl232fm'))
        with open(os.path.join(self.base, '.lyl232fm', 'info'), 'w', encoding='utf-8') as file:
            file.write('{}')
        with open(os.path.join(self.base, 'keep.txt'), 'w', encoding='utf-8') as file:
            file.write('x')

    def test_find_and_remove_empty_dirs(self):
        empty = self.app.find_empty_dirs(self.base)
        self.assertIn(os.path.join(self.base, 'a', 'b'), empty)
        self.assertIn(os.path.join(self.base, 'a'), empty)
        self.assertEqual(self.app.remove_empty_dirs(empty), 2)
        self.assertFalse(os.path.exists(os.path.join(self.base, 'a')))
        self.assertTrue(os.path.exists(os.path.join(self.base, 'keep.txt')))
        self.assertTrue(os.path.exists(os.path.join(self.base, '.lyl232fm')))


if __name__ == '__main__':
    unittest.main()
