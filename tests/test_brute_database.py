import contextlib
import io
import json
import os
import tempfile
import unittest

from base import FileRecord
from database import BruteDatabase
from error import DataError, OperationError


class BruteDatabaseTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_root = self.tmp.name
        self.db = BruteDatabase(self.db_root, logger=lambda msg: None)
        with contextlib.redirect_stdout(io.StringIO()):
            self.db.initialize_database()

    def test_initialize(self):
        self.assertTrue(self.db.is_initialized())

    def test_repository_and_instance_crud(self):
        self.db.new_repository('repo1', 'desc-one')
        self.assertEqual([r.name for r in self.db.repositories()], ['repo1'])
        self.db.new_repository_instance('repo1', 'inst1', 'C:/somewhere')
        instances = self.db.query_repository_instances('repo1')
        self.assertEqual(list(instances), ['inst1'])
        self.assertEqual(instances['inst1'].path, 'C:/somewhere')
        self.db.remove_repository_instance('repo1', 'inst1')
        self.assertEqual(self.db.query_repository_instances('repo1'), {})

    def test_repository_description_allows_spaces(self):
        self.db.new_repository('repo1', 'my description with spaces')
        self.assertEqual(self.db.find_repository('repo1').desc, 'my description with spaces')

    def test_duplicate_repository_raises(self):
        self.db.new_repository('repo1', 'desc-one')
        with self.assertRaises(OperationError):
            self.db.new_repository('repo1', 'desc-two')

    def test_duplicate_instance_raises(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.new_repository_instance('repo1', 'inst1', 'C:/x')
        with self.assertRaises(OperationError):
            self.db.new_repository_instance('repo1', 'inst1', 'C:/y')

    def test_file_records_build_tree_and_paths(self):
        self.db.new_repository('repo1', 'desc-one')
        inserted = self.db.new_file_records('repo1', [
            ('/alpha.txt', FileRecord('alpha', '.txt', 11, 11.5, md5='a' * 32)),
            ('/sub/beta.txt', FileRecord('beta', '.txt', 16, 16.5, md5='b' * 32)),
        ])
        self.assertEqual(inserted, 2)
        files = {self.db.file_record_path(r): r for r in self.db.repository_file_records('repo1')}
        self.assertEqual(set(files), {'alpha.txt', 'sub/beta.txt'})
        self.assertEqual(files['sub/beta.txt'].modified_time, 16.5)

    def test_query_file_record_split_path_excludes_root(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.new_file_records('repo1', [
            ('/alpha.txt', FileRecord('alpha', '.txt', 11, 11.5, md5='a' * 32)),
            ('/sub/beta.txt', FileRecord('beta', '.txt', 16, 16.5, md5='b' * 32)),
        ])
        records = {r.name: r for r in self.db.repository_file_records('repo1')}
        self.assertEqual(self.db.query_file_record_split_path(records['alpha']), ['alpha.txt'])
        self.assertEqual(self.db.query_file_record_split_path(records['beta']), ['sub', 'beta.txt'])

    def test_new_file_records_rejects_existing_id(self):
        self.db.new_repository('repo1', 'desc-one')
        record = FileRecord('x', '.txt', 1, 1.0, file_record_id=5)
        with self.assertRaises(DataError):
            self.db.new_file_records('repo1', [('/x.txt', record)])

    def test_delete_file_records(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.new_file_records('repo1', [
            ('/alpha.txt', FileRecord('alpha', '.txt', 11, 11.5, md5='a' * 32)),
            ('/sub/beta.txt', FileRecord('beta', '.txt', 16, 16.5, md5='b' * 32)),
        ])
        alpha = next(r for r in self.db.repository_file_records('repo1') if r.name == 'alpha')
        self.assertEqual(self.db.delete_file_records([alpha]), 1)
        paths = {self.db.file_record_path(r) for r in self.db.repository_file_records('repo1')}
        self.assertEqual(paths, {'sub/beta.txt'})
        directory = next(r for r in self.db.all_file_records() if r.name == 'sub' and r.children_id)
        with self.assertRaises(DataError):
            self.db.delete_file_records([directory])

    def test_delete_repository_guard(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.new_repository_instance('repo1', 'inst1', 'C:/x')
        with self.assertRaises(DataError):
            self.db.delete_repository('repo1')
        self.db.remove_repository_instance('repo1', 'inst1')
        self.assertTrue(self.db.delete_repository('repo1'))
        self.assertEqual(self.db.repositories(), [])

    def test_find_repository_missing_raises(self):
        with self.assertRaises(OperationError):
            self.db.find_repository('nope')

    def test_jsonl_roundtrip(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.new_repository_instance('repo1', 'inst1', 'C:/somewhere')
        self.db.new_file_records('repo1', [
            ('/alpha.txt', FileRecord('alpha', '.txt', 11, 11.5, md5='a' * 32)),
        ])
        self.db.save_current_image_to_database()

        main = os.path.join(self.db_root, 'main')
        self.assertTrue(os.path.exists(os.path.join(main, 'repositories.jsonl')))
        with open(os.path.join(main, 'repositories.jsonl'), encoding='utf-8') as file:
            self.assertEqual(json.loads(file.readline()), {'n': 'repo1', 'd': 'desc-one'})

        reloaded = BruteDatabase(self.db_root, logger=lambda msg: None)
        self.assertEqual([r.name for r in reloaded.repositories()], ['repo1'])
        records = reloaded.repository_file_records('repo1')
        self.assertEqual(reloaded.file_record_path(records[0]), 'alpha.txt')
        self.assertEqual(records[0].md5, 'a' * 32)

    def test_save_keeps_previous_generation_backup(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.save_current_image_to_database()
        backup_repo = os.path.join(self.db_root, 'backup', 'repositories.jsonl')
        with open(backup_repo, encoding='utf-8') as file:
            self.assertEqual(file.read().strip(), '')

        self.db.new_repository_instance('repo1', 'inst1', 'C:/x')
        self.db.save_current_image_to_database()
        with open(backup_repo, encoding='utf-8') as file:
            self.assertEqual(json.loads(file.readline())['n'], 'repo1')
        self.assertFalse(os.path.exists(os.path.join(self.db_root, 'temp_backup')))

    def test_dump_and_restore(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.new_repository_instance('repo1', 'inst1', 'C:/x')
        self.db.new_file_records('repo1', [
            ('/alpha.txt', FileRecord('alpha', '.txt', 11, 11.5, md5='a' * 32)),
        ])
        self.db.save_current_image_to_database()

        dump_dir = os.path.join(self.db_root, 'dump')
        self.db.dump_database(dump_dir)

        restored = BruteDatabase(os.path.join(self.db_root, 'restored'), logger=lambda msg: None)
        restored.restore_database(dump_dir)
        self.assertEqual([r.name for r in restored.repositories()], ['repo1'])
        records = restored.repository_file_records('repo1')
        self.assertEqual(restored.file_record_path(records[0]), 'alpha.txt')

    def test_file_move_roundtrip(self):
        self.db.new_repository('repo1', 'desc-one')
        self.db.new_file_records('repo1', [
            ('/old.txt', FileRecord('old', '.txt', 11, 11.5)),
            ('/new.txt', FileRecord('new', '.txt', 11, 12.5)),
        ])
        ids = {self.db.file_record_path(record): record.file_record_id
               for record in self.db.repository_file_records('repo1')}
        self.assertTrue(self.db.new_file_move(ids['old.txt'], ids['new.txt'], True))
        self.assertEqual(self.db.find_final_file_record_id(ids['old.txt']), ids['new.txt'])
        self.db.save_current_image_to_database()

        reloaded = BruteDatabase(self.db_root, logger=lambda msg: None)
        moves = reloaded.file_moves()
        self.assertEqual(set(moves), {ids['old.txt']})
        self.assertEqual(moves[ids['old.txt']].new_file_record_id, ids['new.txt'])
        self.assertTrue(moves[ids['old.txt']].confirmed)


if __name__ == '__main__':
    unittest.main()
