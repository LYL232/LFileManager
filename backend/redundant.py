"""文件查重相关的纯逻辑，供脚本和 GUI 两个前端共用。"""

from os.path import exists, join
from typing import Dict, List

from base import FileRecord
from database import Database


def classify_by_size_and_md5(
        md5_to_file_records: Dict[str, List[FileRecord]]
) -> Dict[int, Dict[str, List[FileRecord]]]:
    """把按 md5 聚合的记录按大小再分类，返回 [大小] -> [md5] -> [文件记录]。"""
    size_md5_to_file_records = {}
    for md5, records in md5_to_file_records.items():
        for record in records:
            size = record.size
            size_classified = size_md5_to_file_records.get(size, None)
            if size_classified is None:
                size_md5_to_file_records[size] = size_classified = {}
            size_md5_classified = size_classified.get(md5, None)
            if size_md5_classified is None:
                size_classified[md5] = size_md5_classified = []
            size_md5_classified.append(record)
    return size_md5_to_file_records


def find_instance_for_record(db: Database, record: FileRecord):
    """在受管理实例中寻找该文件记录对应的物理实例，找不到返回 None。"""
    rel = db.query_file_record_path(record).strip('/')
    for repository in db.repositories():
        for instance in db.query_repository_instances(repository.name).values():
            if instance.path is not None and exists(join(instance.path, *rel.split('/'))):
                return instance
    return None
