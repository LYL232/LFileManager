import contextlib
import io
import unittest
from unittest import mock

from scripts.base import BaseScript, DataBaseScript


class InputNormalizationTest(unittest.TestCase):
    def test_input_query_accepts_normal_answers(self):
        for answer in ('y', 'yes', '是'):
            with mock.patch('builtins.input', return_value=answer):
                self.assertTrue(BaseScript.input_query('prompt'))
        with mock.patch('builtins.input', return_value='n'):
            self.assertFalse(BaseScript.input_query('prompt'))

    def test_input_query_ignores_bom(self):
        for answer in ('\ufeffy', ' \ufeff yes \n', '\ufeff是'):
            with mock.patch('builtins.input', return_value=answer):
                self.assertTrue(BaseScript.input_query('prompt'))

    def test_query_actions_exact_ignores_bom(self):
        called = []

        def action():
            called.append(True)
            return True

        with mock.patch('builtins.input', return_value='\ufeffa'), \
                contextlib.redirect_stdout(io.StringIO()):
            DataBaseScript.query_actions(
                'choose',
                exact_response_actions={'a': ('do a', action)},
            )
        self.assertEqual(called, [True])

    def test_query_actions_command_ignores_bom(self):
        called = []

        def action(inputs):
            called.append(inputs)
            return True

        with mock.patch('builtins.input', return_value='\ufeffls file.txt'), \
                contextlib.redirect_stdout(io.StringIO()):
            DataBaseScript.query_actions(
                'choose',
                cmd_response_actions={'ls': ('[file]', 'list', action)},
            )
        self.assertEqual(called, ['ls file.txt'])


if __name__ == '__main__':
    unittest.main()
