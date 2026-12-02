import os
import tempfile
import unittest

from tests._helpers import make_temp_config, run_cli


class CliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name
        self.db_root = os.path.join(self.root, 'db')
        self.config = make_temp_config(self.db_root)
        self.src = os.path.join(self.root, 'src')
        os.makedirs(os.path.join(self.src, 'sub'))
        with open(os.path.join(self.src, 'alpha.txt'), 'w', encoding='utf-8') as file:
            file.write('hello alpha')
        with open(os.path.join(self.src, 'sub', 'beta.txt'), 'w', encoding='utf-8') as file:
            file.write('hello beta world')

    def assert_ok(self, result):
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_full_flow(self):
        self.assert_ok(run_cli(self.config, ['init_db']))
        self.assert_ok(run_cli(self.config, ['mkrepo', 'repo1', 'desc-one']))
        self.assert_ok(run_cli(self.config, ['mkins', self.src, 'repo1', 'inst1']))
        self.assert_ok(run_cli(self.config, ['sync', self.src], input_text='y\n'))

        fr = run_cli(self.config, ['fr', 'repo1'])
        self.assert_ok(fr)
        self.assertIn('alpha.txt', fr.stdout)
        self.assertIn('sub/beta.txt', fr.stdout)

        size = run_cli(self.config, ['size', 'repo1'])
        self.assert_ok(size)
        self.assertIn('27B', size.stdout)

        self.assert_ok(run_cli(self.config, ['ls']))
        self.assert_ok(run_cli(self.config, ['fin', 'alpha']))
        self.assert_ok(run_cli(self.config, ['fis', '.txt']))
        self.assert_ok(run_cli(self.config, [
            'qde', self.src,
            os.path.join(self.root, 'md5.log'),
            os.path.join(self.root, 'in.log'),
            os.path.join(self.root, 'not.log'),
        ], input_text='n\n'))
        self.assert_ok(run_cli(self.config, ['qrf']))
        self.assert_ok(run_cli(self.config, ['cm', 'inst1']))

        dump = os.path.join(self.root, 'dump')
        self.assert_ok(run_cli(self.config, ['dump_db', dump]))
        self.assert_ok(run_cli(self.config, ['init_db', dump]))
        self.assert_ok(run_cli(self.config, ['ls']))

    def test_duplicate_repository_fails(self):
        self.assert_ok(run_cli(self.config, ['init_db']))
        self.assert_ok(run_cli(self.config, ['mkrepo', 'repo1', 'desc-one']))
        result = run_cli(self.config, ['mkrepo', 'repo1', 'desc-two'])
        self.assertEqual(result.returncode, 1)
        self.assertIn('已经被创建', result.stderr)

    def test_repository_description_allows_spaces(self):
        self.assert_ok(run_cli(self.config, ['init_db']))
        self.assert_ok(run_cli(self.config, ['mkrepo', 'repo1', 'my description with spaces']))
        result = run_cli(self.config, ['ls'])
        self.assert_ok(result)
        self.assertIn('my description with spaces', result.stdout)

    def test_query_commands_auto_initialize(self):
        for args in (['fin', 'anything'], ['fis', '.txt'], ['qrf']):
            with tempfile.TemporaryDirectory() as tmp:
                db_root = os.path.join(tmp, 'db')
                config = make_temp_config(db_root)
                result = run_cli(config, args)
                self.assert_ok(result)
                self.assertTrue(os.path.exists(os.path.join(db_root, 'main', 'repositories.jsonl')))

    def test_validation_still_active_under_optimized_mode(self):
        self.assert_ok(run_cli(self.config, ['init_db']))
        result = run_cli(self.config, ['fr', 'nonexist'], optimized=True)
        self.assertEqual(result.returncode, 1)
        self.assertIn('不存在', result.stderr)


if __name__ == '__main__':
    unittest.main()
