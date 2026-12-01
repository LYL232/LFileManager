"""同步相关的纯逻辑，供脚本和 GUI 两个前端共用。"""

from dataclasses import dataclass
from typing import Callable, Dict, List, Set

from base import FileRecord


@dataclass(frozen=True)
class SyncDiff:
    """本地文件记录与数据库文件记录的对比结果。"""
    local_only: Set[str]
    db_only: Set[str]
    conflict: List[str]
    matched_count: int


def compute_sync_diff(
        local_records: Dict[str, FileRecord],
        db_records: List[FileRecord],
        db_path_of: Callable[[FileRecord], str],
) -> SyncDiff:
    """对比本地文件记录与数据库文件记录，返回结构化差异。"""
    db_by_path = {db_path_of(each): each for each in db_records}
    local_paths = set(local_records.keys())
    db_paths = set(db_by_path.keys())
    common_path = local_paths & db_paths
    local_only = local_paths - db_paths
    db_only = db_paths - local_paths
    conflict = [
        path for path in common_path
        if local_records[path].size != db_by_path[path].size
        or local_records[path].modified_time != db_by_path[path].modified_time
    ]
    return SyncDiff(
        local_only=local_only,
        db_only=db_only,
        conflict=conflict,
        matched_count=len(common_path) - len(conflict),
    )
