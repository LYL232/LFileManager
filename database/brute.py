from __future__ import annotations

from dataclasses import dataclass, field
import json
from time import time

from .database import Database, Transaction
from error import OperationError, DataError, RunTimeError, CodingError
import os
from os.path import exists, join, abspath, dirname

from typing import Dict, List, Tuple, Callable
from base import Repository, RepositoryInstance, FileRecord, FileMove
import shutil


def _get_data_base_file_paths(directory_path: str) -> Tuple[str, str, str, str, str]:
    return (
        join(directory_path, 'repositories.jsonl'),
        join(directory_path, 'repository_root.jsonl'),
        join(directory_path, 'repository_instance.jsonl'),
        join(directory_path, 'file_record.jsonl'),
        join(directory_path, 'file_move.jsonl'),
    )


@dataclass(slots=True)
class BruteDatabaseImage:
    # 所有仓库
    repository: Dict[str, Repository] = field(default_factory=dict)

    # 所有仓库具有的实例的记录
    repository_instance: Dict[str, Dict[str, RepositoryInstance]] = field(default_factory=dict)

    # 每个仓库的根文件记录
    repository_root: Dict[str, int] = field(default_factory=dict)

    # 所有文件记录:ID到文件记录
    file_record: Dict[int, FileRecord] = field(default_factory=dict)

    # 所有文件记录 ID 到仓库内相对路径（不持久化，加载后在内存中展开）
    file_record_path: Dict[int, str] = field(default_factory=dict)

    # 文件移动指针：旧文件记录 ID -> 移动指针
    file_move: Dict[int, FileMove] = field(default_factory=dict)

    # 下一个文件记录ID
    next_file_record_id: int = 0

    @property
    def copy(self) -> BruteDatabaseImage:
        repository_instance = {}
        for repo_name, repo_instances in self.repository_instance.items():
            repository_instance[repo_name] = {
                instance_name: instance.copy for instance_name, instance in repo_instances.items()
            }
        return BruteDatabaseImage(
            repository={key: value.copy for key, value in self.repository.items()},
            repository_instance=repository_instance,
            repository_root=self.repository_root.copy(),
            file_record={key: value.copy for key, value in self.file_record.items()},
            file_record_path=self.file_record_path.copy(),
            file_move={key: FileMove(
                old_file_record_id=value.old_file_record_id,
                new_file_record_id=value.new_file_record_id,
                confirmed=value.confirmed,
            ) for key, value in self.file_move.items()},
            next_file_record_id=self.next_file_record_id
        )

    def _write_image_to_directory(self, directory_path: str):
        """把镜像完整写入指定目录的四个 jsonl 文件，目录必须已存在。"""
        (
            repository_file_path,
            repository_root_file_path,
            repository_instance_file_path,
            file_record_path,
            file_move_path
        ) = _get_data_base_file_paths(directory_path)
        with open(repository_file_path, 'w', encoding='utf-8') as file:
            for name, repository in self.repository.items():
                file.write(json.dumps(
                    {'n': name, 'd': repository.desc},
                    ensure_ascii=False
                ) + '\n')
        with open(repository_root_file_path, 'w', encoding='utf-8') as file:
            for name, root_file_id in self.repository_root.items():
                file.write(json.dumps(
                    {'n': name, 'r': root_file_id},
                    ensure_ascii=False
                ) + '\n')
        with open(repository_instance_file_path, 'w', encoding='utf-8') as file:
            for repository_name, repository_instances in self.repository_instance.items():
                for instance_name, instance in repository_instances.items():
                    file.write(json.dumps({
                        'r': repository_name,
                        'i': instance_name,
                        'p': instance.path,
                    }, ensure_ascii=False) + '\n')
        with open(file_record_path, 'w', encoding='utf-8') as file:
            for file_record in self.file_record.values():
                if file_record.file_record_id is None:
                    raise CodingError('保存文件记录时文件记录id不能为None')
                file.write(json.dumps({
                    'id': file_record.file_record_id,
                    'n': file_record.name,
                    's': file_record.suffix,
                    'z': file_record.size,
                    't': file_record.modified_time,
                    'd': file_record.directory_file_record_id,
                    'm': file_record.md5,
                }, ensure_ascii=False) + '\n')
        with open(file_move_path, 'w', encoding='utf-8') as file:
            for file_move in self.file_move.values():
                file.write(json.dumps({
                    'o': file_move.old_file_record_id,
                    'n': file_move.new_file_record_id,
                    'c': file_move.confirmed,
                }, ensure_ascii=False) + '\n')


class BruteDatabase(Database):
    def __init__(self, data_base_root_path: str, logger: Callable = print):
        if data_base_root_path.startswith('%'):
            # 百分号开头的特殊处理，将百分号替换为项目根目录
            data_base_root_path = abspath(join(dirname(__file__), '..', data_base_root_path[1:]))
        else:
            data_base_root_path = abspath(data_base_root_path)

        self.data_base_root_path = data_base_root_path
        self.main_database_path = join(data_base_root_path, 'main')
        self.backup_database_path = join(data_base_root_path, 'backup')
        self.temp_backup_database_path = join(data_base_root_path, 'temp_backup')
        self.logger = logger

        self._current_image = self._load_image_from_file(self.main_database_path) \
            if self.is_initialized() else BruteDatabaseImage()

    @staticmethod
    def _build_file_record_paths(
            file_record: Dict[int, FileRecord],
            repository_root: Dict[str, int]
    ) -> Dict[int, str]:
        """在内存中展开每个文件记录相对仓库根的路径。"""
        paths: Dict[int, str] = {}
        for root_id in repository_root.values():
            root = file_record.get(root_id)
            if root is None:
                continue
            paths[root_id] = ''
            stack = [(root_id, '')]
            while stack:
                parent_id, parent_path = stack.pop()
                parent = file_record[parent_id]
                for child_id in parent.children_id.values():
                    child = file_record[child_id]
                    child_path = f'{parent_path}/{child.full_name}' if parent_path else child.full_name
                    paths[child_id] = child_path
                    stack.append((child_id, child_path))
        return paths

    @classmethod
    def _load_image_from_file(cls, directory_path: str) -> BruteDatabaseImage:
        (
            repository_file_path,
            repository_root_file_path,
            repository_instance_file_path,
            file_record_path,
            file_move_path
        ) = _get_data_base_file_paths(directory_path)
        repository = {}
        repository_root = {}
        repository_instance = {}
        file_record = {}
        file_move = {}
        with open(repository_file_path, 'r', encoding='utf-8') as file:
            for line in file:
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                name = item.get('n', item.get('name'))
                repository[name] = Repository(name, item.get('d', item.get('desc')))
        with open(repository_root_file_path, 'r', encoding='utf-8') as file:
            for line in file:
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                name = item.get('n', item.get('name'))
                repository_root[name] = int(item.get('r', item.get('root_file_id')))
        with open(repository_instance_file_path, 'r', encoding='utf-8') as file:
            for line in file:
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                repository_name = item.get('r', item.get('repository_name'))
                instance_name = item.get('i', item.get('instance_name'))
                repository_instances = repository_instance.setdefault(repository_name, {})
                repository_instances[instance_name] = RepositoryInstance(
                    repository_name=repository_name,
                    instance_name=instance_name,
                    path=item.get('p', item.get('path'))
                )
        with open(file_record_path, 'r', encoding='utf-8') as file:
            for line in file:
                line = line.strip()
                if not line:
                    continue
                item = json.loads(line)
                file_record_id = int(item.get('id', item.get('file_record_id')))
                directory_file_record_id = item.get('d', item.get('directory_file_record_id'))
                if directory_file_record_id is not None:
                    directory_file_record_id = int(directory_file_record_id)
                file_record[file_record_id] = FileRecord(
                    file_record_id=file_record_id,
                    name=item.get('n', item.get('name')),
                    suffix=item.get('s', item.get('suffix')),
                    size=int(item.get('z', item.get('size'))),
                    modified_time=float(item.get('t', item.get('modified_time'))),
                    directory_file_record_id=directory_file_record_id,
                    md5=item.get('m', item.get('md5')),
                )
        # 从父指针重建 children_id，保证加载后内存中的目录树完整
        for record in file_record.values():
            if record.directory_file_record_id is not None:
                parent = file_record.get(record.directory_file_record_id)
                if parent is not None:
                    parent.children_id[record.full_name] = record.file_record_id
        if exists(file_move_path):
            with open(file_move_path, 'r', encoding='utf-8') as file:
                for line in file:
                    line = line.strip()
                    if not line:
                        continue
                    item = json.loads(line)
                    old_id = int(item.get('o', item.get('old_file_record_id')))
                    new_id = int(item.get('n', item.get('new_file_record_id')))
                    confirmed = bool(item.get('c', item.get('confirmed')))
                    file_move[old_id] = FileMove(
                        old_file_record_id=old_id,
                        new_file_record_id=new_id,
                        confirmed=confirmed,
                    )

        next_file_record_id = (max(file_record.keys()) + 1) if file_record else 0
        return BruteDatabaseImage(
            repository=repository,
            repository_instance=repository_instance,
            repository_root=repository_root,
            file_record=file_record,
            file_record_path=cls._build_file_record_paths(file_record, repository_root),
            file_move=file_move,
            next_file_record_id=next_file_record_id
        )

    def save_current_image_to_database(self):
        """原子地落盘当前镜像：先写临时目录，再用 os.replace 替换 main。"""
        os.makedirs(self.main_database_path, exist_ok=True)
        if exists(self.temp_backup_database_path):
            shutil.rmtree(self.temp_backup_database_path)
        os.makedirs(self.temp_backup_database_path, exist_ok=False)

        # 第一步：把完整的新镜像写到临时目录，失败时 main 和 backup 都不受影响
        try:
            self._current_image._write_image_to_directory(self.temp_backup_database_path)
        except Exception as e:
            shutil.rmtree(self.temp_backup_database_path, ignore_errors=True)
            raise RunTimeError(f'写入临时数据库时发生异常：{e}')

        # 第二步：把当前 main 复制到 backup，作为上一代快照
        if exists(self.backup_database_path):
            shutil.rmtree(self.backup_database_path)
        os.makedirs(self.backup_database_path, exist_ok=False)
        main_files = _get_data_base_file_paths(self.main_database_path)
        backup_files = _get_data_base_file_paths(self.backup_database_path)
        try:
            for main_file, backup_file in zip(main_files, backup_files):
                if exists(main_file):
                    shutil.copy2(main_file, backup_file)
                else:
                    with open(backup_file, 'w', encoding='utf-8'):
                        pass
        except Exception as e:
            shutil.rmtree(self.backup_database_path, ignore_errors=True)
            shutil.rmtree(self.temp_backup_database_path, ignore_errors=True)
            raise RunTimeError(f'备份主数据库时发生异常：{e}')

        # 第三步：逐个原子替换 main 里的四个文件，失败时用 backup 回滚
        staging_files = _get_data_base_file_paths(self.temp_backup_database_path)
        try:
            for staging_file, main_file in zip(staging_files, main_files):
                os.replace(staging_file, main_file)
        except Exception as e:
            try:
                for backup_file, main_file in zip(backup_files, main_files):
                    if exists(backup_file):
                        os.replace(backup_file, main_file)
            except Exception as internal_e:
                raise RunTimeError(f'写入主数据库失败且无法回滚，写入异常：{e}，回滚异常：{internal_e}')
            raise RunTimeError(f'写入主数据库时发生异常：{e}')

        shutil.rmtree(self.temp_backup_database_path, ignore_errors=True)

    def copy_current_image(self) -> BruteDatabaseImage:
        return self._current_image.copy

    def reset_current_image(self, image: BruteDatabaseImage):
        self._current_image = image

    def begin_transaction(self) -> BruteTransaction:
        return BruteTransaction(self)

    def initialize_database(self):
        if self.is_initialized():
            return
        print(f'初始化数据库于{self.data_base_root_path}')
        (
            repository_file_path,
            repository_root_file_path,
            repository_instance_file_path,
            file_record_path,
            file_move_path
        ) = _get_data_base_file_paths(self.main_database_path)
        os.makedirs(self.main_database_path, exist_ok=True)
        with open(repository_file_path, 'w', encoding='utf-8') as _:
            pass
        with open(repository_root_file_path, 'w', encoding='utf-8') as _:
            pass
        with open(repository_instance_file_path, 'w', encoding='utf-8') as _:
            pass
        with open(file_record_path, 'w', encoding='utf-8') as _:
            pass
        with open(file_move_path, 'w', encoding='utf-8') as _:
            pass

    def is_initialized(self) -> bool:
        return all(exists(each) for each in _get_data_base_file_paths(self.main_database_path)[:4])

    def delete_database(self):
        """
        高危操作：删除所有表
        :return:
        """
        shutil.rmtree(self.data_base_root_path, ignore_errors=True)
        self._current_image = BruteDatabaseImage()
        self.logger('执行完毕')

    def dump_database(self, directory_path: str):
        os.makedirs(directory_path, exist_ok=True)
        for src, dst in zip(
                _get_data_base_file_paths(self.main_database_path),
                _get_data_base_file_paths(directory_path)
        ):
            shutil.copy2(src, dst)

    def restore_database(self, directory_path: str):
        self._current_image = self._load_image_from_file(directory_path)
        self.save_current_image_to_database()

    def close(self):
        """无需操作"""

    def _new_repository(self, name: str, desc: str) -> bool:
        if name in self._current_image.repository.keys():
            raise OperationError(f'{name}仓库已经存在')

        self._current_image.repository[name] = new_repo = Repository(name, desc)
        record_id = self._current_image.next_file_record_id
        root_record = FileRecord(
            new_repo.name,
            '.root', 0, time(),
            file_record_id=self._current_image.next_file_record_id,
        )
        self._current_image.repository_root[name] = record_id
        self._current_image.file_record[record_id] = root_record
        self._current_image.next_file_record_id += 1
        return True

    def is_repository_exists(self, name: str) -> bool:
        return name in self._current_image.repository.keys()

    def find_repository(self, name: str) -> Repository:
        res = self._current_image.repository.get(name, None)
        if res is None:
            raise OperationError(f'名字为{name}的仓库不存在')
        return res

    def query_repository_instances(self, repository_name: str) -> Dict[str, RepositoryInstance]:
        return self._current_image.repository_instance.get(repository_name, {}).copy()

    def repositories(self) -> List[Repository]:
        return list(self._current_image.repository.values()).copy()

    def delete_repository(self, name: str):
        image = self._current_image
        if name not in image.repository.keys():
            raise DataError(f'并未找到名字为{name}的仓库')
        root_id = image.repository_root.get(name)
        if root_id is not None:
            root = image.file_record.get(root_id)
            if root is not None and root.children_id:
                raise DataError(f'仍存在{name}仓库的文件记录，无法删除')
        if image.repository_instance.get(name):
            raise DataError(f'仍存在{name}仓库的实例记录，无法删除')
        image.repository.pop(name)
        image.repository_root.pop(name, None)
        image.repository_instance.pop(name, None)
        if root_id is not None:
            image.file_record.pop(root_id, None)
            image.file_record_path.pop(root_id, None)
        return True

    def is_repository_instance_exists(self, repository_name: str, instance_name: str) -> bool:
        repository_instances = self._current_image.repository_instance.get(repository_name, None)
        if repository_instances is None:
            return False
        return instance_name in repository_instances.keys()

    def new_repository_instance(
            self,
            repository_name: str,
            instance_name: str,
            path: str
    ) -> bool:
        repository_instances = self._find_repository_instances(repository_name)
        if instance_name in repository_instances.keys():
            raise OperationError(f'{repository_name}中已经存在{instance_name}实例')
        repository_instances[instance_name] = RepositoryInstance(repository_name, instance_name, path)
        return True

    def _find_repository_instances(self, repository_name: str) -> Dict[str, RepositoryInstance]:
        repository = self.find_repository(repository_name)
        repository_instances = self._current_image.repository_instance.get(repository.name, None)
        if repository_instances is None:
            repository_instances = self._current_image.repository_instance[repository.name] = {}
        return repository_instances

    def update_repository_instance(self, repository_name: str, instance_name: str, path: str) -> bool:
        repository_instances = self._find_repository_instances(repository_name)
        if instance_name not in repository_instances.keys():
            raise OperationError(f'仓库：{repository_name}不存在名为{instance_name}的实例')
        repository_instances[instance_name] = RepositoryInstance(repository_name, instance_name, path)
        return True

    def reset_repository_instance_path(self, repository_name: str, instance_name: str) -> bool:
        repository_instances = self._find_repository_instances(repository_name)
        instance = repository_instances.get(instance_name, None)
        if instance is None:
            raise OperationError(f'仓库：{repository_name}不存在名为{instance_name}的实例')
        instance.path = None
        return True

    def remove_repository_instance(self, repository_name: str, instance_name: str) -> bool:
        repository_instances = self._find_repository_instances(repository_name)
        found_instance = repository_instances.get(instance_name, None)
        if found_instance is None:
            raise DataError(f'未找到{repository_name}仓库的{instance_name}实例')
        repository_instances.pop(instance_name)
        return True

    def find_repository_instance(self, repository_name: str, instance_name: str) -> RepositoryInstance:
        repository_instances = self._find_repository_instances(repository_name)
        found_instance = repository_instances.get(instance_name, None)
        if found_instance is None:
            raise DataError(f'未找到{repository_name}仓库的{instance_name}实例')
        return found_instance

    def _write_new_file_records(self, repository_name: str, file_records: List[Tuple[str, FileRecord]]) -> int:
        for path, record in file_records:
            if record.file_record_id is not None:
                raise DataError(f'将要创建的文件记录：{record}\n不能有指定的文件id')
            components = path.strip('/').split('/')
            record.directory_file_record_id = self._ensure_directory_path(
                repository_name, components[:-1]
            )
            if record.directory_file_record_id not in self._current_image.file_record.keys():
                raise DataError(f'找不到{record}的父目录')
            self._new_file_record(record)
        return len(file_records)

    def _ensure_directory_path(self, repository_name: str, components: List[str]) -> int:
        """按路径分量创建缺失的目录记录，返回最终父目录记录 id。"""
        image = self._current_image
        if repository_name not in image.repository_root.keys():
            raise DataError(f'名字为{repository_name}的仓库不存在')
        current_id = image.repository_root[repository_name]
        for component in components:
            current = image.file_record[current_id]
            child_id = current.children_id.get(component)
            if child_id is None:
                directory_record = FileRecord(
                    name=component,
                    suffix='',
                    size=0,
                    modified_time=0.0,
                    directory_file_record_id=current_id,
                    md5=FileRecord.EMPTY_MD5,
                )
                self._new_file_record(directory_record)
                child_id = directory_record.file_record_id
            current_id = child_id
        return current_id

    def _new_file_record(self, record: FileRecord):
        image = self._current_image
        record.file_record_id = image.next_file_record_id
        if record.directory_file_record_id is not None:
            directory_record = image.file_record[record.directory_file_record_id]
            directory_record.children_id[record.full_name] = record.file_record_id
        if record.directory_file_record_id is None:
            record_path = ''
        else:
            parent_path = image.file_record_path.get(record.directory_file_record_id, '')
            record_path = f'{parent_path}/{record.full_name}' if parent_path else record.full_name
        image.file_record[record.file_record_id] = record
        image.file_record_path[record.file_record_id] = record_path
        image.next_file_record_id += 1

    def update_file_records(self, file_records: List[FileRecord]) -> int:
        image = self._current_image
        for each in file_records:
            if each.file_record_id is None or each.file_record_id not in image.file_record.keys():
                raise DataError(f'找不到{each}的文件记录')
            image.file_record[each.file_record_id] = each
        return len(file_records)

    def _find_file_record(self, file_record_id: int) -> FileRecord:
        res = self._current_image.file_record.get(file_record_id, None)
        if res is None:
            raise OperationError(f'找不到id为{file_record_id}的文件记录')
        return res

    def repository_file_records(self, repository_name: str) -> List[FileRecord]:
        root_file_record = self._find_file_record(self._current_image.repository_root[repository_name])
        res = self._find_directory_file_records(root_file_record)
        if res[0].file_record_id != root_file_record.file_record_id:
            raise RunTimeError('遍历仓库文件记录时结果不一致')
        res.pop(0)
        return [each for each in res if not each.children_id]

    def _find_directory_file_records(self, file_record: FileRecord) -> List[FileRecord]:
        """找到该文件记录下的所有文件记录"""
        res = [file_record]
        for name in sorted(file_record.children_id.keys()):
            child_id = file_record.children_id[name]
            res.extend(self._find_directory_file_records(self._find_file_record(child_id)))
        return res

    def delete_file_records(self, file_records: List[FileRecord]) -> int:
        image = self._current_image
        for each in file_records:
            if each.file_record_id is None or each.file_record_id not in image.file_record.keys():
                raise DataError(f'找不到{each}的文件记录')
            if each.children_id:
                raise DataError(f'不能删除仍包含子记录的目录：{each}')
        for each in file_records:
            record = image.file_record.pop(each.file_record_id)
            image.file_record_path.pop(record.file_record_id, None)
            if record.directory_file_record_id is not None:
                parent = image.file_record.get(record.directory_file_record_id)
                if parent is not None:
                    parent.children_id.pop(record.full_name, None)
        deleted_ids = {each.file_record_id for each in file_records}
        for old_id in list(image.file_move.keys()):
            move = image.file_move[old_id]
            if move.old_file_record_id in deleted_ids or move.new_file_record_id in deleted_ids:
                image.file_move.pop(old_id, None)
        return len(file_records)

    def all_file_records(self) -> List[FileRecord]:
        return list(self._current_image.file_record.values())

    def query_common_size_without_md5_files(self) -> Dict[int, List[FileRecord]]:
        size_classified = {}
        for record in self.all_file_records():
            if record.children_id or record.directory_file_record_id is None:
                # 目录节点或根目录不参与查重
                continue
            if record.md5 != FileRecord.EMPTY_MD5:
                continue
            size_classified.setdefault(record.size, []).append(record)
        return {size: records for size, records in size_classified.items() if len(records) > 1}

    def query_common_md5_files(self) -> Dict[str, List[FileRecord]]:
        md5_classified = {}
        for record in self.all_file_records():
            if record.children_id or record.directory_file_record_id is None:
                continue
            if record.md5 == FileRecord.EMPTY_MD5:
                continue
            md5_classified.setdefault(record.md5, []).append(record)
        return {md5: records for md5, records in md5_classified.items() if len(records) > 1}

    def file_record_path(self, record: FileRecord) -> str:
        if record.file_record_id is not None:
            return self._current_image.file_record_path.get(record.file_record_id, '')
        return ''

    def find_in_file_path(
            self, record_property: str, keyword: str, repository_name: str | None = None
    ) -> List[FileRecord]:
        if repository_name is None:
            # 如果没指定就是搜索所有仓库
            res = []
            for name in self._current_image.repository.keys():
                res.extend(self._find_file_in_repository(record_property, keyword, name))
            return res
        return self._find_file_in_repository(record_property, keyword, repository_name)

    def _find_file_in_repository(self, record_property: str, keyword: str, repository_name: str) -> List[FileRecord]:
        image = self._current_image
        root_file_id = image.repository_root[repository_name]
        root_file = image.file_record[root_file_id]
        if not hasattr(root_file, record_property):
            raise OperationError(f'文件记录没有{record_property}的属性')
        if not isinstance(getattr(root_file, record_property), str):
            raise OperationError(f'文件记录的{record_property}属性不是字符串')
        return self._find_file_in_directory(record_property, keyword, root_file)

    def _find_file_in_directory(self, record_property: str, keyword: str, record: FileRecord):
        image = self._current_image
        res = []
        for child_file_record_id in record.children_id.values():
            child_file_record: FileRecord = image.file_record[child_file_record_id]
            property_value = getattr(child_file_record, record_property)
            if isinstance(property_value, str) and keyword in property_value and not child_file_record.children_id:
                res.append(child_file_record)
            if len(child_file_record.children_id) > 0:
                res.extend(self._find_file_in_directory(record_property, keyword, child_file_record))
        return res

    def query_file_record_ids_by_size_and_md5(
            self, size: int, md5: str, repository_name: str = None
    ) -> List[int]:
        image = self._current_image
        if repository_name is None:
            res = []
            for repository_root_id in image.repository_root.values():
                res.extend(self._query_directory_file_record_ids_by_size_and_md5(
                    image.file_record[repository_root_id], size, md5
                ))
            return res
        return self._query_directory_file_record_ids_by_size_and_md5(
            image.file_record[image.repository_root[repository_name]], size, md5
        )

    def _query_directory_file_record_ids_by_size_and_md5(
            self, file_record: FileRecord, size: int, md5: str
    ) -> List[int]:
        image = self._current_image
        if len(file_record.children_id) == 0:
            if file_record.size == size and file_record.md5 == md5:
                return [file_record.file_record_id]
            return []
        res = []
        for child_id in file_record.children_id.values():
            child_record: FileRecord = image.file_record[child_id]
            res.extend(self._query_directory_file_record_ids_by_size_and_md5(
                child_record, size, md5
            ))
        return res

    def query_file_record_split_path(self, file_record: FileRecord) -> List[str]:
        path = self.file_record_path(file_record)
        return path.split('/') if path else []

    def file_moves(self) -> Dict[int, FileMove]:
        """返回所有移动指针的拷贝，键为旧文件记录 ID。"""
        return self._current_image.file_move.copy()

    def new_file_move(
            self,
            old_file_record_id: int,
            new_file_record_id: int,
            confirmed: bool,
    ) -> bool:
        image = self._current_image
        if old_file_record_id == new_file_record_id:
            raise DataError('文件移动指针的旧记录与新记录不能相同')
        old_record = image.file_record.get(old_file_record_id)
        new_record = image.file_record.get(new_file_record_id)
        if old_record is None or new_record is None:
            raise DataError('文件移动指针引用的文件记录不存在')
        if old_record.children_id or new_record.children_id:
            raise DataError('文件移动指针只能用于文件记录')
        if old_file_record_id in image.file_move:
            raise DataError(f'文件记录{old_file_record_id}已经存在移动指针')
        if self.find_final_file_record_id(new_file_record_id) == old_file_record_id:
            raise DataError('文件移动指针会形成环')
        image.file_move[old_file_record_id] = FileMove(
            old_file_record_id=old_file_record_id,
            new_file_record_id=new_file_record_id,
            confirmed=confirmed,
        )
        return True

    def update_file_move_confirmation(self, old_file_record_id: int, confirmed: bool) -> bool:
        image = self._current_image
        move = image.file_move.get(old_file_record_id)
        if move is None:
            raise DataError(f'找不到旧文件记录{old_file_record_id}的移动指针')
        image.file_move[old_file_record_id] = FileMove(
            old_file_record_id=move.old_file_record_id,
            new_file_record_id=move.new_file_record_id,
            confirmed=confirmed,
        )
        return True

    def find_final_file_record_id(self, file_record_id: int) -> int:
        image = self._current_image
        current = file_record_id
        visited = set()
        while current in image.file_move:
            if current in visited:
                raise CodingError(f'文件移动指针存在环：{current}')
            visited.add(current)
            current = image.file_move[current].new_file_record_id
        return current


class BruteTransaction(Transaction):
    def __init__(self, database: BruteDatabase):
        self.database = database
        self.transaction_image = database.copy_current_image()

    def commit(self):
        self.database.save_current_image_to_database()

    def rollback(self):
        self.database.reset_current_image(self.transaction_image)
