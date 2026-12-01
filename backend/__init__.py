"""后端通用逻辑层，供脚本（CLI）与 GUI 两个前端共用。

本模块只承载与具体交互界面无关的业务逻辑，不应直接使用 input/print；
任何需要用户确认或输出的行为都通过返回值或回调交由前端处理。
"""

from .config import (
    DEFAULT_DATABASE_CONFIG,
    load_database_config,
    open_database,
    resolve_database_config,
)
from .sync import SyncDiff, compute_sync_diff
from .redundant import classify_by_size_and_md5, find_instance_for_record
from .application import (
    Callbacks,
    FileManagerApp,
    Option,
    SyncPlan,
    human_readable_size,
)

__all__ = [
    'DEFAULT_DATABASE_CONFIG',
    'load_database_config',
    'open_database',
    'resolve_database_config',
    'SyncDiff',
    'compute_sync_diff',
    'classify_by_size_and_md5',
    'find_instance_for_record',
    'Callbacks',
    'FileManagerApp',
    'Option',
    'SyncPlan',
    'human_readable_size',
]
