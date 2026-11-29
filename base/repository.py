from __future__ import annotations
from dataclasses import dataclass
from typing import List, Tuple
from os.path import isdir, join, abspath
import hashlib
from os.path import join
import os
import time
from datetime import datetime

from base import FileRecord
from error import OperationError


@dataclass(init=False, slots=True)
class Repository:
    """
    仓库：对应一个或者多个实际的存储位置
    """
    name: str
    desc: str  # 仓库描述

    def __init__(self, name: str, desc: str):
        self.name = name
        self.desc = desc

    @property
    def copy(self) -> Repository:
        return Repository(self.name, self.desc)


@dataclass(slots=True)
class RepositoryInstance:
    """
    仓库实际存在的位置和位置名称
    """
    repository_name: str
    instance_name: str  # 是一个能区分物理存储位置的字符串，比如"第一台笔记本的机械盘"
    path: str | None = None  # 该仓库实例目前的路径

    @property
    def copy(self) -> RepositoryInstance:
        return RepositoryInstance(self.repository_name, self.instance_name, self.path)

    @classmethod
    def get_file_paths_of_dir(cls, dir_abs_path: str) -> List[str]:
        """
        获取指定绝对路径下的所有文件的绝对路径
        :param dir_abs_path: 目录的绝对路径
        :return: 所有文件的绝对路径
        """
        if not isdir(dir_abs_path):
            return []
        res = []
        for each in os.listdir(dir_abs_path):
            file = join(dir_abs_path, each)
            if isdir(file):
                res.extend(cls.get_file_paths_of_dir(file))
            else:
                res.append(file)
        return res

    def get_directory_file_records(self, dir_abs_path: str) -> List[Tuple[str, FileRecord]]:
        """
        递归获取指定绝对路径下的所有文件记录，返回(仓库内相对路径, 文件记录)列表
        :param dir_abs_path: 目录的绝对路径
        :return: (相对路径, 文件记录)列表
        """
        if not isdir(dir_abs_path):
            return []
        root_path = abspath(self.path)
        res = []
        for each in sorted(os.listdir(dir_abs_path)):
            file = join(dir_abs_path, each)
            if isdir(file):
                res.extend(self.get_directory_file_records(file))
            else:
                relative = os.path.relpath(file, root_path).replace(os.sep, '/')
                _, name, suffix = FileRecord.format_path(relative)
                res.append(('/' + relative, FileRecord(
                    name=name,
                    suffix=suffix,
                    size=os.path.getsize(file),
                    modified_time=float(os.path.getmtime(file)),
                    md5=FileRecord.EMPTY_MD5,
                )))
        return res

    def instance_file_records(self) -> List[Tuple[str, FileRecord]]:
        """
        获取该实例根路径目录下的所有文件记录，返回(仓库内相对路径, 文件记录)列表
        :return: (相对路径, 文件记录)列表
        """
        if self.path is None or not isdir(self.path):
            return []
        root_path = abspath(self.path)
        res = []
        for each in sorted(os.listdir(root_path)):
            if each == '.lyl232fm':
                continue
            file = join(root_path, each)
            if isdir(file):
                res.extend(self.get_directory_file_records(file))
            else:
                _, name, suffix = FileRecord.format_path(each)
                res.append(('/' + each, FileRecord(
                    name=name,
                    suffix=suffix,
                    size=os.path.getsize(file),
                    modified_time=float(os.path.getmtime(file)),
                    md5=FileRecord.EMPTY_MD5,
                )))
        return res

    def compute_file_record_md5(self, file_record_path: str) -> str:
        """
        计算文件记录的md5
        :param file_record_path: 文件记录路径
        :return: md5
        """
        if self.path is None:
            raise OperationError(f'仓库{self.repository_name}的{self.instance_name}实例没有注册路径')
        m = hashlib.md5()
        if not file_record_path.startswith('/'):
            raise OperationError(f'文件记录路径必须以/开头：{file_record_path}')
        file_record_path = file_record_path[1:]
        with open(join(self.path, *(file_record_path.split('/'))), 'rb') as file:
            while True:
                data = file.read(FileRecord.FILE_MD5_COMPUTE_READ_BUFFER)
                if not data:
                    break
                m.update(data)
        return m.hexdigest()
