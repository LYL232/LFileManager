import unittest
from unittest import mock

import run


class RunConfigTest(unittest.TestCase):
    def test_returns_explicit_config_unchanged(self):
        self.assertEqual(run.resolve_database_config('some/path.json'), 'some/path.json')

    def test_uses_project_config_file_when_present(self):
        with mock.patch('run.exists', return_value=True):
            result = run.resolve_database_config(None)
        self.assertIsInstance(result, str)
        self.assertTrue(result.endswith('database_config.json'))

    def test_falls_back_to_builtin_config_when_file_missing(self):
        with mock.patch('run.exists', return_value=False):
            result = run.resolve_database_config(None)
        self.assertEqual(result, run.DEFAULT_DATABASE_CONFIG)


if __name__ == '__main__':
    unittest.main()
