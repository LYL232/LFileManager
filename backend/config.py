"""配置解析与数据库打开逻辑，供脚本和 GUI 两个前端共用。"""

import json
from os.path import abspath, exists, join

from database import DATABASE_CLASS


DEFAULT_DATABASE_CONFIG = {'database': 'brute', 'data_base_root_path': '%.lfm_default_database'}


def resolve_database_config(database_config):
    """解析数据库配置：显式传入直接用，否则优先读项目内的 database_config.json，缺失则回退内置默认值。"""
    if database_config is not None:
        return database_config
    default_path = abspath(join(__file__, '..', 'database_config.json'))
    if exists(default_path):
        return default_path
    return dict(DEFAULT_DATABASE_CONFIG)


def load_database_config(database_config) -> dict:
    """把任意形式的数据库配置（路径字符串、字典或 None）解析为字典。"""
    resolved = resolve_database_config(database_config)
    if isinstance(resolved, str):
        with open(resolved, 'r', encoding='utf-8-sig') as file:
            return json.load(file)
    return resolved


def open_database(database_config: dict):
    """根据配置字典打开数据库连接。"""
    config = dict(database_config)
    database = config.pop('database')
    return DATABASE_CLASS[database](**config)
