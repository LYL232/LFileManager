import json
import os
import subprocess
import sys

from tests import PROJECT_ROOT

RUN_PY = os.path.join(PROJECT_ROOT, 'run.py')


def make_temp_config(db_root: str) -> str:
    """在 db_root 下写一个 database_config.json，返回其路径。"""
    os.makedirs(db_root, exist_ok=True)
    config_path = os.path.join(db_root, 'config.json')
    with open(config_path, 'w', encoding='utf-8') as file:
        json.dump({'database': 'brute', 'data_base_root_path': db_root}, file)
    return config_path


def run_cli(config_path: str, args, input_text: str | None = None, optimized: bool = False):
    """以子进程方式调用 run.py，方便测试真实的命令行入口。"""
    cmd = [sys.executable]
    if optimized:
        cmd.append('-O')
    cmd += [RUN_PY, '--database_config', config_path]
    cmd += list(args)
    kwargs = dict(
        text=True,
        capture_output=True,
        cwd=PROJECT_ROOT,
        encoding='utf-8',
        errors='replace',
    )
    if input_text is not None:
        kwargs['input'] = input_text
    else:
        kwargs['stdin'] = subprocess.DEVNULL
    return subprocess.run(cmd, **kwargs)
