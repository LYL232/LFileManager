"""面向 CLI 与 GUI 共用的操作门面。

本模块把每个命令封装成返回结构化结果的方法，所有需要用户参与的交互点
（确认、选择、通知、进度）都通过回调协议交给前端实现，自身不使用
``input`` 或 ``print``。
"""
from __future__ import annotations

import json
import os
import shutil
import time
import hashlib
from dataclasses import dataclass, field
from json.decoder import JSONDecodeError
from os.path import abspath, dirname, exists, isdir, join
from typing import Callable, Dict, Iterable, List, Protocol, Sequence, Set, Tuple

from base import FileMove, FileRecord, Repository, RepositoryInstance
from database import Database, name_single_character_check
from error import CodingError, DataError, OperationError, RunTimeError

from .redundant import classify_by_size_and_md5, find_instance_for_record


def human_readable_size(byte_size: int) -> str:
    """把字节数转换为便于阅读的大小字符串。"""
    if byte_size < 1024.0:
        return f'{byte_size}B'
    byte_size /= 1024.0
    if byte_size < 1024:
        return '%.2fKB' % byte_size
    byte_size /= 1024.0
    if byte_size < 1024:
        return '%.2fMB' % byte_size
    byte_size /= 1024.0
    if byte_size < 1024:
        return '%.2fGB' % byte_size
    byte_size /= 1024.0
    return '%.2fTB' % byte_size


@dataclass(frozen=True)
class Option:
    """提供给前端的菜单选项。"""
    key: str
    hint: str
    args_hint: str | None = None


@dataclass(frozen=True)
class SyncPlan:
    """一个仓库实例的同步计划，供 GUI 以勾选表方式展示。"""
    repository_instance: RepositoryInstance
    instance_path: str
    local_records: Dict[str, FileRecord]
    db_records: Dict[str, FileRecord]
    local_only: Set[str]
    db_only: Set[str]
    conflict: List[str]
    matched_count: int
    moves_to_apply: List['MoveToApply'] = field(default_factory=list)
    move_candidates: List['MoveCandidate'] = field(default_factory=list)


@dataclass(frozen=True)
class MoveToApply:
    """已知移动：把本地文件从旧路径移动到链尾路径。"""
    source_path: str
    target_path: str
    old_record: FileRecord
    final_record: FileRecord
    confirmed: bool


@dataclass(frozen=True)
class MoveCandidate:
    """疑似移动：数据库缺失记录与本地新增文件的大小配对候选。"""
    db_record: FileRecord
    local_path: str
    local_record: FileRecord


class Callbacks(Protocol):
    """前端需要实现的交互回调协议。"""

    def confirm(self, message: str) -> bool:
        """向用户确认，返回是否同意。"""
        ...

    def choose(self, prompt: str, options: Sequence[Option]) -> str:
        """向用户询问选择，返回用户输入（可能带命令参数）。"""
        ...

    def notify(self, message: str) -> None:
        """展示一条通知。"""
        ...

    def progress(self, done: int, total: int) -> bool:
        """汇报进度，返回 False 表示取消。"""
        ...


class NullCallbacks:
    """不进行任何交互的回调实现，供只读或无交互场景使用。"""

    def confirm(self, message: str) -> bool:
        return False

    def choose(self, prompt: str, options: Sequence[Option]) -> str:
        return ''

    def notify(self, message: str) -> None:
        pass

    def progress(self, done: int, total: int) -> bool:
        return True


class FileManagerApp:
    """包装一个 ``Database``，对外提供命令级别的结构化操作。"""

    MD5_COMPUTING_SAVE_FREQUENCY = 3

    def __init__(self, database: Database, callbacks: Callbacks | None = None):
        self.db = database
        self.callbacks = callbacks or NullCallbacks()

    # ------------------------------------------------------------------
    # 基础交互与事务辅助
    # ------------------------------------------------------------------
    def _confirm(self, message: str) -> bool:
        return self.callbacks.confirm(message)

    def _choose(self, prompt: str, options: Sequence[Option]) -> str:
        return self.callbacks.choose(prompt, options)

    def _notify(self, message: str) -> None:
        self.callbacks.notify(message)

    def _progress(self, done: int, total: int) -> bool:
        if total <= 0:
            return True
        if not self.callbacks.progress(done, total):
            raise OperationError('操作已取消')
        return True

    def _transaction(self, func: Callable, *args, **kwargs):
        transaction = self.db.begin_transaction()
        try:
            res = func(*args, **kwargs)
            transaction.commit()
            return res
        except Exception:
            transaction.rollback()
            raise

    def _ensure_initialized(self):
        if not self.db.is_initialized():
            self.db.initialize_database()

    def _menu(
            self,
            prompt: str,
            exact_opts: Dict[str, str],
            cmd_opts: Dict[str, Tuple[str, str]],
            exact_handlers: Dict[str, Callable[[], bool]],
            cmd_handlers: Dict[str, Callable[[str], bool]],
    ):
        """渲染一个菜单并循环分发，直到某个处理器返回 True 结束。"""
        options = [Option(key, hint) for key, hint in exact_opts.items()]
        options += [Option(key, hint, args_hint) for key, (args_hint, hint) in cmd_opts.items()]
        while True:
            choice = self._choose(prompt, options)
            if choice in ('s', 'skip'):
                return
            if choice in exact_handlers:
                if exact_handlers[choice]():
                    return
                continue
            for key, handler in cmd_handlers.items():
                if choice.startswith(key):
                    if handler(choice):
                        return
                    break

    def _output_lines(self, lines: Iterable[str], path: str | None = None):
        """把字符串列表输出到标准输出（经 notify）或指定文件。"""
        if path is None:
            for line in lines:
                self._notify(line)
            return
        if exists(path):
            raise OperationError(f'ls 将要输出的文件：{path}已经存在')
        try:
            with open(path, 'w', encoding='utf8') as file:
                for line in lines:
                    file.write(f'{line}\n')
            self._notify(f'已写入{path}')
        except Exception as e:
            raise OperationError(f'无法写入文件：{path}，原因是：{e}')

    def _handle_ls(self, raw: str, lines: Iterable[str]):
        parts = raw.split(' ')
        if len(parts) > 2:
            raise OperationError(f'ls命令只能接受一个参数，但是却收到了多个参数：{parts[1:]}')
        self._output_lines(lines, parts[1] if len(parts) == 2 else None)

    # ------------------------------------------------------------------
    # 仓库与实例
    # ------------------------------------------------------------------
    def list_repositories(self) -> List[Repository]:
        self._ensure_initialized()
        return self.db.repositories()

    def create_repository(self, name: str, desc: str) -> Repository:
        self._ensure_initialized()
        if not (isinstance(name, str) and isinstance(desc, str)):
            raise OperationError(f'名字和描述必须为字符串，但是名字为：{name}，描述为：{desc}')
        if not (0 < len(name) <= 255 and 0 < len(desc) <= 255):
            raise OperationError('名字和描述不能为空，且长度不能超过255')
        if self.db.is_repository_exists(name):
            raise OperationError(f'仓库名字：{name}已经被创建')

        def action():
            if not self.db.new_repository(name, desc):
                raise RunTimeError(f'创建仓库: {name}失败')
            return self.db.find_repository(name)

        return self._transaction(action)

    def remove_repository(self, name: str):
        self._ensure_initialized()
        if not (0 < len(name) <= 255):
            raise OperationError('名字不能为空，且长度不能超过255')

        def action():
            if not self.db.delete_repository(name):
                raise OperationError(f'目录名字：{name}不存在或者不为空，无法删除')

        self._transaction(action)

    def list_repository_instances(self, name: str) -> Dict[str, RepositoryInstance]:
        self._ensure_initialized()
        return self.db.query_repository_instances(name)

    def get_repository_by_name_or_local(self, name: str | None = None) -> Repository:
        self._ensure_initialized()
        if name is None:
            try:
                name = self._load_instance_info(self._find_maintain_directory('.'))['repository']
            except (JSONDecodeError, FileNotFoundError) as e:
                self._notify(str(e))
                raise OperationError('请指定查询的目录名字')
        return self.db.find_repository(name)

    def create_repository_instance(
            self,
            path: str = '.',
            repository_name: str | None = None,
            instance_name: str | None = None,
    ) -> RepositoryInstance:
        if instance_name is not None and not name_single_character_check(instance_name):
            raise DataError('实例名字存在违法字符')
        self._ensure_initialized()
        path = abspath(path)
        if instance_name is not None and not (0 < len(instance_name) <= 255):
            raise OperationError('实例名字允许的最大长度为255')
        if not isdir(path):
            raise OperationError(f'{path}不是一个目录')
        repository_instance = self._get_repository_instance_from_path(
            path, repository_name, instance_name
        )
        self._notify(
            f'已登记仓库实例：{repository_instance.repository_name}/'
            f'{repository_instance.instance_name} -> {repository_instance.path}'
        )
        self._notify('请使用 sync 命令将本地文件同步到内存镜像')
        return repository_instance

    def cancel_management(self, tag: str) -> int:
        if not len(tag):
            raise OperationError('标识不能为空')
        for repository in self.db.repositories():
            instances = self.db.query_repository_instances(repository.name)
            if tag not in instances:
                continue
            instance = instances[tag]

            def action():
                if not self.db.remove_repository_instance(repository.name, tag):
                    raise OperationError(f'删除实例：{tag}失败')
                fm_info = join(instance.path, '.lyl232fm', 'info') if instance.path else None
                if fm_info and exists(fm_info):
                    try:
                        os.remove(fm_info)
                        return 0
                    except Exception as e:
                        self._notify(f'由于{e}的原因，没能成功删除管理文件夹:{fm_info}')
                self._notify('请记得删除该目录下的.lyl232fm文件夹')
                return 0

            return self._transaction(action)
        raise OperationError(f'标识：{tag}不存在')

    # ------------------------------------------------------------------
    # 文件记录查询
    # ------------------------------------------------------------------
    def repository_file_records(self, name: str | None = None) -> List[FileRecord]:
        repository = self.get_repository_by_name_or_local(name)
        return self.db.repository_file_records(repository.name)

    def query_size(self, name: str | None = None) -> str:
        records = self.repository_file_records(name)
        return human_readable_size(sum(each.size for each in records))

    def find_in_column(self, column: str, keyword: str) -> List[FileRecord]:
        self._ensure_initialized()
        return self.db.find_in_file_path(column, keyword.strip())

    def find_in_name(self, keyword: str) -> List[FileRecord]:
        return self.find_in_column('name', keyword)

    def find_in_suffix(self, keyword: str) -> List[FileRecord]:
        return self.find_in_column('suffix', keyword)

    # ------------------------------------------------------------------
    # 数据库初始化 / 导出 / 清空
    # ------------------------------------------------------------------
    def initialize_database(self, dumped_data_path: str | None = None):
        self.db.initialize_database()
        if dumped_data_path is None or not exists(dumped_data_path):
            return
        self._notify(f'正在从{dumped_data_path}读取备份的数据')
        self.db.restore_database(dumped_data_path)
        self._notify('恢复完成')

    def dump_database(self, out_dir: str):
        if exists(out_dir) and os.listdir(out_dir):
            raise OperationError(f'输出目录{out_dir}必须为空。')
        self.db.dump_database(out_dir)
        self._notify(f'数据已写入{out_dir}')

    def delete_database(self):
        """不询问地删除整个数据库（高危操作，由前端自行确认后调用）。"""
        self.db.delete_database()

    def clear_database(self):
        if not self._confirm('您将删除本程序需要的所有数据表，是否继续？'):
            self._notify('已取消')
            return False
        while True:
            inputs = self._choose(
                '在删除前，将会导出所有数据到一个目录，请指定那个目录，并且确认那个目录不存在，默认为当前目录的.lyl232fm/dumped_data；'
                '输入 q 退出\n'
                'lyl232fm:',
                [],
            )
            if inputs == '':
                inputs = join(abspath('.'), '.lyl232fm')
                os.makedirs(inputs, exist_ok=True)
                inputs = join(inputs, 'dumped_data')
            if inputs in ('q', 'quit', 'exit'):
                self._notify('已取消')
                return False
            if exists(inputs):
                self._notify(f'路径{inputs}已经存在，请重新输入。')
                continue
            dir_path = abspath(dirname(inputs))
            if not exists(dir_path):
                os.makedirs(dir_path, exist_ok=True)
            self.db.dump_database(inputs)
            break
        self.db.delete_database()
        return True

    # ------------------------------------------------------------------
    # 安全删除
    # ------------------------------------------------------------------
    def delete_file_records(self, records: List[FileRecord]) -> int:
        records = self._expand_to_move_chains(records)
        deleted = self._transaction(self.db.delete_file_records, file_records=records)
        self._notify(f'删除了{deleted}条文件记录')
        return deleted

    def _expand_to_move_chains(self, records: List[FileRecord]) -> List[FileRecord]:
        """把待删记录扩展为其所在的整条移动链表（含所有指针连接的两端）。"""
        ids = {record.file_record_id for record in records if record.file_record_id is not None}
        if not ids:
            return list(records)
        moves = self.db.file_moves()
        changed = True
        while changed:
            changed = False
            for old_id, move in moves.items():
                if old_id in ids and move.new_file_record_id not in ids:
                    ids.add(move.new_file_record_id)
                    changed = True
                if move.new_file_record_id in ids and old_id not in ids:
                    ids.add(old_id)
                    changed = True
        all_records = self.db.all_file_records()
        by_id = {record.file_record_id: record for record in all_records}
        expanded = [by_id[record_id] for record_id in ids if record_id in by_id]
        for record in records:
            if record.file_record_id in ids and record not in expanded:
                expanded.append(record)
        return expanded

    def delete_file_records_safely(self, records: List[FileRecord]) -> int:
        records = list(records)
        for record in records:
            if record.md5 == FileRecord.EMPTY_MD5 or record.file_record_id is None:
                raise CodingError('检查文件记录是否可以安全删除时需要保证该文件记录的md5值和文件id是有效的')
        deleting_ids = {record.file_record_id for record in records}
        to_delete: List[FileRecord] = []
        not_save_to_delete: List[FileRecord] = []
        for record in records:
            same_ids = set(self.db.query_file_record_ids_by_size_and_md5(
                size=record.size, md5=record.md5
            ))
            file_id = record.file_record_id
            if file_id not in same_ids:
                raise RunTimeError(f'文件记录与数据库不一致：{record}对应的数据库文件记录不存在')
            if same_ids - deleting_ids:
                to_delete.append(record)
            else:
                not_save_to_delete.append(record)
        if not to_delete and not not_save_to_delete:
            return 0
        if not_save_to_delete:
            for record in not_save_to_delete:
                self._notify(self.db.query_file_record_path(record))
            if self._confirm('上述的文件记录内容在数据库中没有记录的备份，请问是否删除这些文件记录？'):
                to_delete.extend(not_save_to_delete)
        return self.delete_file_records(to_delete)

    def safe_delete_file_records(
            self, records: List[FileRecord]
    ) -> Tuple[List[FileRecord], List[FileRecord]]:
        """把待删记录分成“有备份可安全删除”与“无备份需警告”两组，不执行删除。"""
        records = list(records)
        for record in records:
            if record.md5 == FileRecord.EMPTY_MD5 or record.file_record_id is None:
                raise CodingError('检查文件记录是否可以安全删除时需要保证该文件记录的md5值和文件id是有效的')
        deleting_ids = {record.file_record_id for record in records}
        safe, unsafe = [], []
        for record in records:
            same_ids = set(self.db.query_file_record_ids_by_size_and_md5(
                size=record.size, md5=record.md5
            ))
            if record.file_record_id not in same_ids:
                raise RunTimeError(f'文件记录与数据库不一致：{record}对应的数据库文件记录不存在')
            if same_ids - deleting_ids:
                safe.append(record)
            else:
                unsafe.append(record)
        return safe, unsafe

    # ------------------------------------------------------------------
    # 同步
    # ------------------------------------------------------------------
    def sync_instance(
            self,
            path: str = '.',
            repository_name: str | None = None,
            instance_name: str | None = None,
    ):
        self._ensure_initialized()
        path = abspath(path)
        if not isdir(path):
            raise OperationError(f'{path}不是一个目录')
        repository_instance = self._get_repository_instance_from_path(
            path, repository_name, instance_name, allow_create=False
        )
        self._sync_repository_instance(repository_instance, path)

    def compute_sync_plan(
            self,
            path: str = '.',
            repository_name: str | None = None,
            instance_name: str | None = None,
    ) -> SyncPlan:
        """计算同步计划，不执行任何交互或修改。"""
        self._ensure_initialized()
        path = abspath(path)
        if not isdir(path):
            raise OperationError(f'{path}不是一个目录')
        repository_instance = self._get_repository_instance_from_path(
            path, repository_name, instance_name, allow_create=False
        )
        db_records = self.db.repository_file_records(repository_instance.repository_name)
        local_records = dict(repository_instance.instance_file_records())
        return self._build_sync_plan(repository_instance, path, local_records, db_records)

    def _build_sync_plan(
            self,
            repository_instance: RepositoryInstance,
            instance_path: str,
            local_records: Dict[str, FileRecord],
            db_records: List[FileRecord],
    ) -> SyncPlan:
        """构建移动感知的同步计划。"""
        db_path_of = self.db.query_file_record_path
        db_by_path = {db_path_of(record): record for record in db_records}
        id_to_record = {record.file_record_id: record for record in db_records}
        moves = self.db.file_moves()
        superseded_ids = set(moves.keys())

        final_by_path: Dict[str, FileRecord] = {}
        superseded_by_path: Dict[str, FileRecord] = {}
        for record in db_records:
            if record.file_record_id in superseded_ids:
                superseded_by_path[db_path_of(record)] = record
            else:
                final_by_path[db_path_of(record)] = record

        local_paths = set(local_records.keys())
        final_paths = set(final_by_path.keys())
        old_paths = set(superseded_by_path.keys())

        common_paths = local_paths & final_paths
        local_only = local_paths - final_paths - old_paths
        db_only = final_paths - local_paths
        conflict = [
            path for path in common_paths
            if local_records[path].size != final_by_path[path].size
            or local_records[path].modified_time != final_by_path[path].modified_time
        ]

        moves_to_apply: List[MoveToApply] = []
        for old_path in sorted(local_paths & old_paths):
            old_record = superseded_by_path[old_path]
            final_id = self.db.find_final_file_record_id(old_record.file_record_id)
            final_record = id_to_record.get(final_id)
            if final_record is None:
                continue
            target_path = db_path_of(final_record)
            if target_path in local_paths:
                local_only.add(old_path)
                continue
            moves_to_apply.append(MoveToApply(
                source_path=old_path,
                target_path=target_path,
                old_record=old_record,
                final_record=final_record,
                confirmed=all(move.confirmed for _, move in self._move_chain(old_record.file_record_id)),
            ))
            db_only.discard(target_path)

        move_candidates: List[MoveCandidate] = []
        local_by_size: Dict[int, List[str]] = {}
        for path in local_only:
            local_by_size.setdefault(local_records[path].size, []).append(path)
        for old_path in sorted(db_only):
            db_record = final_by_path[old_path]
            for local_path in sorted(local_by_size.get(db_record.size, [])):
                move_candidates.append(MoveCandidate(
                    db_record=db_record,
                    local_path=local_path,
                    local_record=local_records[local_path],
                ))

        return SyncPlan(
            repository_instance=repository_instance,
            instance_path=instance_path,
            local_records=local_records,
            db_records=db_by_path,
            local_only=local_only,
            db_only=db_only,
            conflict=conflict,
            matched_count=len(common_paths) - len(conflict),
            moves_to_apply=moves_to_apply,
            move_candidates=move_candidates,
        )

    def _move_chain(self, start_id: int) -> List[Tuple[int, 'FileMove']]:
        """从起始记录沿移动指针走到链尾，返回 [(旧ID, 指针), ...]。"""
        moves = self.db.file_moves()
        chain: List[Tuple[int, FileMove]] = []
        current = start_id
        visited = set()
        while current in moves:
            if current in visited:
                raise CodingError(f'文件移动指针存在环：{current}')
            visited.add(current)
            move = moves[current]
            chain.append((current, move))
            current = move.new_file_record_id
        return chain

    def insert_file_records(
            self,
            repository_instance: RepositoryInstance,
            path_record_pairs: List[Tuple[str, FileRecord]],
            compute_md5: bool = True,
    ) -> int:
        if compute_md5:
            return sum(self._insert_file_records_with_md5(
                repository_instance, repository_instance.repository_name, path_record_pairs
            ))
        return self._transaction(
            self.db.new_file_records,
            repository_instance.repository_name,
            file_records=path_record_pairs,
        )

    def update_file_records(
            self,
            repository_instance: RepositoryInstance,
            records: List[FileRecord],
            compute_md5: bool = True,
    ) -> int:
        if compute_md5:
            return sum(self._file_md5_computing_transactions(
                repository_instance, records, self.db.update_file_records
            ))
        return self._transaction(self.db.update_file_records, file_records=records)

    def delete_local_files(self, instance_path: str, relative_paths: Iterable[str]) -> int:
        deleted = 0
        for rel in relative_paths:
            real_path = join(instance_path, *(rel.strip('/').split('/')))
            if exists(real_path):
                os.remove(real_path)
                deleted += 1
        return deleted

    def copy_records_from_other_instances(
            self,
            repository_instance: RepositoryInstance,
            instance_path: str,
            records: List[FileRecord],
    ) -> Tuple[int, Set[str]]:
        """从其它受管理实例复制缺失文件，返回（复制数, 未找到的路径集合）。"""
        other_dir_paths = self._get_valid_repository_instances_paths(
            repository_instance.repository_name, {repository_instance.instance_name}
        )
        found_file_paths, not_found_paths = self._find_file_in_other_managements(
            repository_instance, instance_path, records
        )
        items = list(found_file_paths.items())
        for i, (local_real_path, real_path) in enumerate(items):
            if exists(local_real_path):
                raise CodingError(
                    f'复制文件的目标路径不应该存在文件：{local_real_path}，'
                    f'请检查是否是由于Windows默认路径不区分大小写造成的'
                )
            os.makedirs(dirname(local_real_path), exist_ok=True)
            shutil.copy2(real_path, local_real_path)
            self._progress(i + 1, len(items))
        return len(items), not_found_paths

    def find_empty_dirs(self, path: str) -> List[str]:
        """返回 path 下所有（或删空后将成为）空目录，从深到浅排列，跳过 .lyl232fm。"""
        result: List[str] = []

        def collect(dir_path: str) -> bool:
            entries = [name for name in os.listdir(dir_path) if name != '.lyl232fm']
            empty = True
            for name in entries:
                full = join(dir_path, name)
                if isdir(full):
                    if collect(full):
                        result.append(full)
                    else:
                        empty = False
                else:
                    empty = False
            return empty

        collect(path)
        return result

    def remove_empty_dirs(self, dir_paths: Iterable[str]) -> int:
        """删除给定的空目录，返回实际删除的数量。"""
        removed = 0
        for dir_path in dir_paths:
            try:
                if isdir(dir_path) and not os.listdir(dir_path):
                    os.rmdir(dir_path)
                    removed += 1
            except OSError:
                pass
        return removed

    def _sync_repository_instance(self, repository_instance: RepositoryInstance, path: str):
        db_records = self.db.repository_file_records(repository_instance.repository_name)
        local_path_records = repository_instance.instance_file_records()
        if len(db_records) == 0:
            total_size = sum(each.size for _, each in local_path_records)
            if self._confirm(
                    f'有{len(local_path_records)}个文件共{human_readable_size(total_size)}，'
                    f'是否计算md5并更新至数据库中？'
            ):
                created_records = sum(self._insert_file_records_with_md5(
                    repository_instance, repository_instance.repository_name, local_path_records
                ))
                if created_records != len(local_path_records):
                    raise RunTimeError(
                        f'在往数据库写入数据后，理应写入{len(local_path_records)}行记录，但只写入了{created_records}行'
                    )
            else:
                created_records = self._transaction(
                    self.db.new_file_records,
                    repository_instance.repository_name,
                    file_records=local_path_records
                )
            self._notify(f'更新了{created_records}条记录')
            return

        local_records = dict(local_path_records)
        plan = self._build_sync_plan(repository_instance, path, local_records, db_records)
        self._print_sync_preview(plan)
        if not self._confirm('是否按上述清单执行同步？'):
            self._notify('已取消')
            return

        self._process_move_candidates(repository_instance, plan)
        self._apply_moves_to_apply(repository_instance, plan)

        local_records = dict(repository_instance.instance_file_records())
        db_records = self.db.repository_file_records(repository_instance.repository_name)
        self._process_remaining_diffs(repository_instance, path, local_records, db_records)

        if self._check_empty_dir(path) and self._confirm('检测到存在空目录，是否删除它们？'):
            self._remove_empty_dir(path)

    def _print_sync_preview(self, plan: SyncPlan):
        lines = ['=' * 80, '同步变更清单']
        lines.append(f'新增(本地有、数据库无): {len(plan.local_only)}')
        for p in sorted(plan.local_only):
            lines.append(f'  + {p}')
        lines.append(f'删除(数据库有、本地无): {len(plan.db_only)}')
        for p in sorted(plan.db_only):
            lines.append(f'  - {p}')
        lines.append(f'修改(两边都有但大小或时间不同): {len(plan.conflict)}')
        for p in sorted(plan.conflict):
            lines.append(f'  ~ {p}')
        lines.append(f'应用移动: {len(plan.moves_to_apply)}')
        for move in plan.moves_to_apply:
            lines.append(f'  > {move.source_path} -> {move.target_path}')
        lines.append(f'疑似移动(需确认): {len(plan.move_candidates)}')
        for candidate in plan.move_candidates:
            lines.append(f'  ? {self.db.query_file_record_path(candidate.db_record)} -> {candidate.local_path}')
        lines.append(f'匹配(无需改动): {plan.matched_count}')
        lines.append('=' * 80)
        self._notify('\n'.join(lines))

    def _process_move_candidates(self, repository_instance: RepositoryInstance, plan: SyncPlan):
        by_db: Dict[int, List[MoveCandidate]] = {}
        for candidate in plan.move_candidates:
            by_db.setdefault(candidate.db_record.file_record_id, []).append(candidate)

        for candidates in by_db.values():
            db_record = candidates[0].db_record
            old_path = self.db.query_file_record_path(db_record)
            target = self._ask_move_target(old_path, candidates)
            if target is None:
                continue
            confirmed = self._ask_move_confirmation(old_path, target.local_path)
            if confirmed is None:
                continue
            if confirmed:
                self.record_file_move(repository_instance, db_record, target.local_path, target.local_record, True)
            elif db_record.md5 != FileRecord.EMPTY_MD5:
                new_real_path = join(
                    plan.instance_path, *target.local_path.strip('/').split('/')
                )
                if self._compute_file_md5(new_real_path) == db_record.md5:
                    self.record_file_move(repository_instance, db_record, target.local_path, target.local_record, True)
                else:
                    self._notify(f'MD5不一致，不记录为移动：{old_path} -> {target.local_path}')
            else:
                self.record_file_move(repository_instance, db_record, target.local_path, target.local_record, False)

    def _ask_move_target(self, old_path: str, candidates: List[MoveCandidate]):
        options = [Option(str(i), f'移动到：{c.local_path}') for i, c in enumerate(candidates)]
        options.append(Option('none', '不是移动'))
        while True:
            choice = self._choose(
                f'数据库记录 {old_path} 在本地缺失，疑似被移动，请选择移动目标：',
                options,
            )
            if choice in ('none', 's', 'skip'):
                return None
            for i, candidate in enumerate(candidates):
                if choice == str(i):
                    return candidate

    def _ask_move_confirmation(self, old_path: str, new_path: str):
        while True:
            choice = self._choose(
                f'确认移动：{old_path} -> {new_path}，请问这是文件移动吗？',
                [Option('y', '是，确定是移动'), Option('u', '不确定')],
            )
            if choice == 'y':
                return True
            if choice == 'u':
                return False
            if choice in ('s', 'skip'):
                return None

    def record_file_move(
            self,
            repository_instance: RepositoryInstance,
            old_record: FileRecord,
            local_path: str,
            local_record: FileRecord,
            confirmed: bool,
    ):
        self._transaction(
            self.db.new_file_records,
            repository_instance.repository_name,
            file_records=[(local_path, local_record)],
        )
        if confirmed and old_record.md5 != FileRecord.EMPTY_MD5:
            local_record.md5 = old_record.md5
            self._transaction(self.db.update_file_records, file_records=[local_record])
        self._transaction(
            self.db.new_file_move,
            old_record.file_record_id,
            local_record.file_record_id,
            confirmed,
        )

    def confirm_move_candidate_by_md5(
            self,
            instance_path: str,
            db_record: FileRecord,
            local_path: str,
    ) -> bool:
        """计算本地新增文件的 MD5，与旧记录 MD5 比对是否一致。"""
        real_path = join(instance_path, *local_path.strip('/').split('/'))
        if not exists(real_path):
            return False
        return self._compute_file_md5(real_path) == db_record.md5

    def _apply_moves_to_apply(self, repository_instance: RepositoryInstance, plan: SyncPlan):
        for move in plan.moves_to_apply:
            if move.confirmed:
                self.move_local_file(plan.instance_path, move.source_path, move.target_path)
                self._notify(f'已移动：{move.source_path} -> {move.target_path}')
                continue
            if self._confirm(
                    f'检测到不确定的移动：{move.source_path} -> {move.target_path}，是否计算MD5确认？'
            ):
                if self._confirm_move_chain_by_md5(repository_instance, plan.instance_path, move):
                    self.move_local_file(plan.instance_path, move.source_path, move.target_path)
                    self._notify(f'已确认并移动：{move.source_path} -> {move.target_path}')
                else:
                    self._notify('MD5不一致或无法确认，按删除旧文件并从其他实例复制处理')
                    self._fallback_delete_and_copy(repository_instance, plan.instance_path, move)
            else:
                self._fallback_delete_and_copy(repository_instance, plan.instance_path, move)

    def move_local_file(self, instance_path: str, source_path: str, target_path: str) -> bool:
        source_real = join(instance_path, *source_path.strip('/').split('/'))
        target_real = join(instance_path, *target_path.strip('/').split('/'))
        if not exists(source_real):
            return False
        if exists(target_real):
            raise OperationError(f'移动目标路径已存在：{target_real}')
        os.makedirs(dirname(target_real), exist_ok=True)
        shutil.move(source_real, target_real)
        return True

    def _confirm_move_chain_by_md5(
            self,
            repository_instance: RepositoryInstance,
            instance_path: str,
            move: MoveToApply,
    ) -> bool:
        source_real = join(instance_path, *self.db.query_file_record_path(move.old_record).strip('/').split('/'))
        if not exists(source_real):
            return False
        other_paths = self._get_valid_repository_instances_paths(
            repository_instance.repository_name, {repository_instance.instance_name}
        )
        other = self._find_single_file_in_repository_instance_paths(move.final_record, other_paths)
        if other is None:
            return False
        if self._compute_file_md5(source_real) != self._compute_file_md5(other):
            return False
        for _, move_ptr in self._move_chain(move.old_record.file_record_id):
            if not move_ptr.confirmed:
                self._transaction(self.db.update_file_move_confirmation, move_ptr.old_file_record_id, True)
        return True

    @staticmethod
    def _compute_file_md5(path: str) -> str:
        m = hashlib.md5()
        with open(path, 'rb') as file:
            while True:
                data = file.read(FileRecord.FILE_MD5_COMPUTE_READ_BUFFER)
                if not data:
                    break
                m.update(data)
        return m.hexdigest()

    def _fallback_delete_and_copy(
            self,
            repository_instance: RepositoryInstance,
            instance_path: str,
            move: MoveToApply,
    ):
        source_real = join(instance_path, *move.source_path.strip('/').split('/'))
        target_real = join(instance_path, *move.target_path.strip('/').split('/'))
        other_paths = self._get_valid_repository_instances_paths(
            repository_instance.repository_name, {repository_instance.instance_name}
        )
        other = self._find_single_file_in_repository_instance_paths(move.final_record, other_paths)
        if other is not None:
            if exists(target_real):
                raise OperationError(f'复制目标路径已存在：{target_real}')
            os.makedirs(dirname(target_real), exist_ok=True)
            shutil.copy2(other, target_real)
            self._remove_single_file(source_real)
        else:
            if self._confirm('没有其他实例可复制新文件，继续将删除旧文件且新文件保持缺失，是否继续？'):
                self._remove_single_file(source_real)
            else:
                self._notify('已保留旧文件')

    def _process_remaining_diffs(
            self,
            repository_instance: RepositoryInstance,
            instance_path: str,
            local_records: Dict[str, FileRecord],
            db_records: List[FileRecord],
    ):
        db_path_of = self.db.query_file_record_path
        moves = self.db.file_moves()
        superseded_ids = set(moves.keys())
        db_final_by_path = {
            db_path_of(record): record
            for record in db_records
            if record.file_record_id not in superseded_ids
        }
        local_paths = set(local_records.keys())
        final_paths = set(db_final_by_path.keys())
        old_paths = {db_path_of(record) for record in db_records if record.file_record_id in superseded_ids}
        common = local_paths & final_paths

        conflict, match_with_md5, match_wo_md5 = {}, {}, {}
        for path in common:
            local_record = local_records[path]
            db_record = db_final_by_path[path]
            if local_record.size == db_record.size and local_record.modified_time == db_record.modified_time:
                if db_record.md5 != FileRecord.EMPTY_MD5:
                    match_with_md5[path] = (local_record, db_record)
                else:
                    match_wo_md5[path] = (local_record, db_record)
            else:
                conflict[path] = (local_record, db_record)

        self._common_path_match_without_db_md5_action(repository_instance, match_wo_md5)
        conflict.update(self._common_path_match_with_db_md5_action(repository_instance, match_with_md5))
        deleted_local = self._common_path_conflict_action(repository_instance, instance_path, conflict)

        db_unique = final_paths - local_paths
        for record in deleted_local:
            db_unique.add(db_path_of(record))
        self._unique_db_records_action(repository_instance, instance_path, db_unique, db_final_by_path)

        local_unique = local_paths - final_paths - old_paths
        self._unique_local_records_action(repository_instance, instance_path, local_unique, local_records)

    def _insert_file_records_with_md5(
            self,
            repository_instance: RepositoryInstance,
            repository_name: str,
            path_record_pairs: List[Tuple[str, FileRecord]],
    ) -> list:
        res, batch = [], []
        last_commit_time = time.time()
        total = len(path_record_pairs)
        for i, (path, record) in enumerate(path_record_pairs):
            record.md5 = repository_instance.compute_file_record_md5(path)
            batch.append((path, record))
            self._progress(i + 1, total)
            if time.time() - last_commit_time > self.MD5_COMPUTING_SAVE_FREQUENCY:
                res.append(self._transaction(
                    self.db.new_file_records, repository_name, file_records=batch
                ))
                batch = []
                last_commit_time = time.time()
        if batch:
            res.append(self._transaction(
                self.db.new_file_records, repository_name, file_records=batch
            ))
        return res

    def _file_md5_computing_transactions(
            self,
            repository_instance: RepositoryInstance,
            records: List[FileRecord],
            func: Callable,
            *args, **kwargs
    ) -> list:
        res, batch = [], []
        last_commit_time = time.time()
        total = len(records)
        for i, record in enumerate(records):
            record.md5 = repository_instance.compute_file_record_md5(
                self.db.query_file_record_path(record)
            )
            batch.append(record)
            self._progress(i + 1, total)
            if time.time() - last_commit_time > self.MD5_COMPUTING_SAVE_FREQUENCY:
                res.append(self._transaction(func, *args, **kwargs, file_records=batch))
                batch = []
                last_commit_time = time.time()
        if batch:
            res.append(self._transaction(func, *args, **kwargs, file_records=batch))
        return res

    def _common_path_match_without_db_md5_action(
            self,
            repository_instance: RepositoryInstance,
            path2records: Dict[str, Tuple[FileRecord, FileRecord]],
    ):
        if len(path2records) == 0:
            return
        total_size = sum(each[0].size for each in path2records.values())
        if not self._confirm(
                f'有{len(path2records)}个文件共{human_readable_size(total_size)}与数据库中记录相匹配，'
                f'且数据库中没有md5记录，是否计算本地文件的md5并更新至数据库记录中？'
        ):
            return
        records = [db_record for _, db_record in path2records.values()]
        updated = sum(self._file_md5_computing_transactions(
            repository_instance, records, self.db.update_file_records
        ))
        self._notify(f'更新了{updated}条数据库记录')

    def _common_path_match_with_db_md5_action(
            self,
            repository_instance: RepositoryInstance,
            path2records: Dict[str, Tuple[FileRecord, FileRecord]],
    ) -> Dict[str, Tuple[FileRecord, FileRecord]]:
        if len(path2records) == 0:
            return {}
        total_size = sum(each[0].size for each in path2records.values())
        if not self._confirm(
                f'有{len(path2records)}个文件共{human_readable_size(total_size)}与数据库中记录相匹配，'
                f'且数据库中有md5记录，是否计算本地文件的md5以确认是否相同？'
        ):
            return {}
        res = {}
        items = list(path2records.items())
        for i, (path, (local_record, db_record)) in enumerate(items):
            md5 = repository_instance.compute_file_record_md5(path)
            self._progress(i + 1, len(items))
            if md5 != db_record.md5:
                res[path] = (local_record, db_record)
        self._notify(f'通过比较md5值，共发现{len(res)}个文件的md5值与数据库中的相应记录不同')
        return res

    def _common_path_conflict_action(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            path2records: Dict[str, Tuple[FileRecord, FileRecord]],
    ) -> List[FileRecord]:
        deleted_records: List[FileRecord] = []
        if len(path2records) == 0:
            return deleted_records

        def action_a():
            for each in sorted(list(path2records.keys())):
                self._notify(each)
            if not self._confirm('上述文件记录更新至数据库。是否继续？'):
                return False
            records = [local_record for local_record, _ in path2records.values()]
            if self._confirm('是否计算这些文件的md5值？'):
                updated = sum(self._file_md5_computing_transactions(
                    repository_instance, records, self.db.update_file_records
                ))
            else:
                updated = self._transaction(self.db.update_file_records, file_records=records)
            self._notify(f'更新了{updated}条数据库记录')
            return True

        def action_b():
            for path, (local_record, _) in path2records.items():
                local_record_path = path.strip('/').split('/')
                if self._remove_single_file(join(instance_directory_path, *local_record_path)):
                    deleted_records.append(local_record)
            return True

        def action_c():
            count = 1
            for path, (local, db) in path2records.items():
                self._notify(f'({count}/{len(path2records)})')
                abort, deleted = self._common_path_conflict_query_each_action(
                    repository_instance, instance_directory_path, path, local, db
                )
                if deleted:
                    deleted_records.append(local)
                if abort:
                    break
                count += 1
            return True

        def action_remove_all():
            removing_records = []
            for path, (local_record, _) in path2records.items():
                real_path = join(instance_directory_path, *path.strip('/').split('/'))
                if not exists(real_path):
                    continue
                removing_records.append((local_record, real_path))
                self._notify(real_path)
            if self._confirm('上述文件将被批量删除，请确认是否删除？') and self._confirm(
                    '上述操作无法被恢复，请确认：'):
                for record, real_path in removing_records:
                    if not exists(real_path):
                        continue
                    try:
                        os.remove(real_path)
                        deleted_records.append(record)
                        self._notify(f'已删除：{real_path}')
                    except Exception as e:
                        self._notify(f'无法删除：{real_path}，原因是：{e}')
            return True

        def action_ls(inputs):
            outputs = []
            for path in sorted(list(path2records.keys())):
                local, db = path2records[path]
                output = path
                if local.size != db.size:
                    output += f'\t大小(本地/数据库)({local.size}/{db.size})'
                if local.modified_time != db.modified_time:
                    output += f'\t修改时间(本地/数据库)({local.modified_date}/{db.modified_date})'
                outputs.append(output)
            self._handle_ls(inputs, outputs)
            return False

        self._menu(
            f'【注意！】共有{len(path2records)}项本地文件记录的文件与数据库中相应记录冲突：请问需要作何处理？',
            {
                'a': '以本地文件记录覆盖数据库中的记录',
                'b': '【注意！】删除本地的这些文件',
                'remove_all': '【注意！】批量删除本地的这些文件',
                'c': '每条记录单独询问',
            },
            {'ls': ('[写入文件路径（可选）]', '列出这些文件的目录路径 [写入指定的文件中]')},
            {
                'a': action_a,
                'b': action_b,
                'remove_all': action_remove_all,
                'c': action_c,
            },
            {'ls': action_ls},
        )
        return deleted_records

    def _common_path_conflict_query_each_action(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            path: str,
            local_record: FileRecord,
            db_record: FileRecord,
    ):
        output = path
        if local_record.size != db_record.size:
            output += f'\n大小(本地/数据库)：({local_record.size}/{db_record.size})'
        if local_record.modified_time != db_record.modified_time:
            output += f'\n修改时间(本地/数据库)：({local_record.modified_date}/{db_record.modified_date})'
        self._notify(output)

        abort = False
        deleted_local_record = False

        def action_a():
            updated = sum(self._file_md5_computing_transactions(
                repository_instance, [local_record], self.db.update_file_records
            ))
            self._notify(f'更新了{updated}条数据库记录')
            return True

        def action_b():
            nonlocal deleted_local_record
            if self._transaction(self.db.update_file_records, file_records=[local_record]) == 1:
                deleted_local_record = True
            return True

        def action_c():
            other_dir_paths = self._get_valid_repository_instances_paths(
                repository_instance.repository_name, {repository_instance.instance_name}
            )
            real_split_path = path.split('/')[1:]
            file_other_real_path = self._find_single_file_in_repository_instance_paths(
                db_record, other_dir_paths
            )
            file_real_path = join(instance_directory_path, *real_split_path)
            if file_other_real_path is not None:
                if not self._confirm(
                        f'将删除：{file_real_path}，并复制{file_other_real_path}到被删除文件的位置，是否继续？'
                ):
                    return False
                os.remove(file_real_path)
                shutil.copy2(file_other_real_path, file_real_path)
            else:
                self._remove_single_file(file_real_path)
            return True

        def action_abort():
            nonlocal abort
            abort = True
            return True

        self._menu(
            '请问对上述冲突记录需要作何处理？',
            {
                'a': '以本地文件记录覆盖数据库中的记录并重新计算md5值',
                'b': '以本地文件记录覆盖数据库中的记录但不重新计算md5值',
                'c': '删除本地的文件，并尝试从其他物理位置复制该文件',
                'abort': '不做改变并结束逐一询问',
            },
            {},
            {
                'a': action_a,
                'b': action_b,
                'c': action_c,
                'abort': action_abort,
            },
            {},
        )
        return abort, deleted_local_record

    def _unique_local_records_action(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            unique_paths: Set[str],
            local_records: Dict[str, FileRecord],
    ):
        if len(unique_paths) == 0:
            return
        unique_paths = sorted(list(unique_paths))

        def action_a():
            path_record_pairs = [(each, local_records[each]) for each in unique_paths]
            if self._confirm(
                    f'这些文件大小共为{human_readable_size(sum([each.size for _, each in path_record_pairs]))}，'
                    f'是否在输入数据库前计算md5值？'
            ):
                created = sum(self._insert_file_records_with_md5(
                    repository_instance, repository_instance.repository_name, path_record_pairs
                ))
            else:
                created = self._transaction(
                    self.db.new_file_records,
                    repository_instance.repository_name,
                    file_records=path_record_pairs
                )
            if created != len(path_record_pairs):
                raise RunTimeError(f'理应插入{len(path_record_pairs)}条数据库文件记录，但只插入了{created}条')
            self._notify(f'插入了{created}条文件记录')
            return True

        def action_b():
            for path in unique_paths:
                self._remove_single_file(join(instance_directory_path, *(path.split('/')[1:])))
            return True

        def action_c():
            count = 1
            for path in unique_paths:
                self._notify(f'({count}/{len(unique_paths)})')
                if self._unique_local_records_query_each_action(
                        repository_instance, instance_directory_path, path, local_records[path]
                ):
                    break
                count += 1
            return True

        def action_remove_all():
            removing_path = []
            for path in unique_paths:
                real_path = join(instance_directory_path, *(path[1:].split('/')))
                if not exists(real_path):
                    continue
                removing_path.append(real_path)
                self._notify(real_path)
            if self._confirm('上述文件将被批量删除，请确认是否删除？') and self._confirm(
                    '上述操作无法被恢复，请确认：'):
                for path in removing_path:
                    if not exists(path):
                        continue
                    try:
                        os.remove(path)
                        self._notify(f'已删除：{path}')
                    except Exception as e:
                        self._notify(f'无法删除：{path}，原因是：{e}')
            return True

        def action_ls(inputs):
            self._handle_ls(inputs, unique_paths)
            return False

        self._menu(
            f'数据库相较本地中缺失{len(unique_paths)}条文件记录，对于这些文件记录请问需要作何处理？',
            {
                'a': '将这些文件记录更新到数据库中',
                'b': '【注意！】删除本地的这些文件',
                'remove_all': '【注意！】批量删除本地的这些文件',
                'c': '每条记录单独询问',
            },
            {'ls': ('[写入文件路径（可选）]', '列出这些文件的目录路径 [写入指定的文件中]')},
            {
                'a': action_a,
                'b': action_b,
                'remove_all': action_remove_all,
                'c': action_c,
            },
            {'ls': action_ls},
        )

    def _unique_local_records_query_each_action(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            path: str,
            record: FileRecord,
    ):
        self._notify(path)
        abort = False

        def action_a():
            if self._confirm(
                    f'该文件大小为{human_readable_size(record.size)}，'
                    f'是否在输入数据库前计算md5值？'
            ):
                created = sum(self._insert_file_records_with_md5(
                    repository_instance, repository_instance.repository_name, [(path, record)]
                ))
            else:
                created = self._transaction(
                    self.db.new_file_records,
                    repository_instance.repository_name,
                    file_records=[(path, record)]
                )
            if created != 1:
                raise RunTimeError(f'理应插入1条数据库文件记录，但插入了{created}条')
            self._notify(f'插入了{created}条文件记录')
            return True

        def action_b():
            self._remove_single_file(join(instance_directory_path, *(path[1:].split('/'))))
            return True

        def action_abort():
            nonlocal abort
            abort = True
            return True

        self._menu(
            '请问对上述本地独有的文件记录需要作何处理？',
            {
                'a': '将该文件记录更新到数据库中',
                'b': '【注意！】删除该文件记录对应的文件',
                'abort': '不做改变并结束逐一询问',
            },
            {},
            {
                'a': action_a,
                'b': action_b,
                'abort': action_abort,
            },
            {},
        )
        return abort

    def _unique_db_records_action(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            unique_paths: Set[str],
            db_records: Dict[str, FileRecord],
    ):
        if len(unique_paths) == 0:
            return

        def action_a():
            sorted_paths = sorted(list(unique_paths))
            records = [db_records[path] for path in sorted_paths]
            if not all(each.file_record_id is not None for each in records):
                raise CodingError('数据库中的文件记录中的文件id不应该为None')
            no_md5_records, md5_records = [], []
            for each in records:
                if each.md5 == FileRecord.EMPTY_MD5:
                    no_md5_records.append(each)
                else:
                    md5_records.append(each)
            if no_md5_records:
                for each in no_md5_records:
                    self._notify(self.db.query_file_record_path(each))
                if self._confirm(
                        '上述文件在数据库中没有MD5值记录，如果删除将无法自动检查是否还有相同内容的文件记录在数据库中，'
                        '是否删除这些文件记录？'
                ):
                    self.delete_file_records(no_md5_records)
            if md5_records:
                for each in md5_records:
                    self._notify(self.db.query_file_record_path(each))
                if self._confirm('将删除上述文件在数据库中的记录，是否继续？'):
                    self.delete_file_records(md5_records)
            return True

        def action_b():
            file_records = [db_records[path] for path in unique_paths]
            self._unique_db_records_copy_from_others(
                repository_instance, instance_directory_path, file_records
            )
            return True

        def action_c():
            count = 1
            for path in unique_paths:
                self._notify(f'({count}/{len(unique_paths)})')
                if self._unique_db_records_query_each_action(
                        repository_instance, instance_directory_path, path, db_records[path]
                ):
                    break
                count += 1
            return True

        def action_ls(inputs):
            self._handle_ls(inputs, sorted(list(unique_paths)))
            return False

        self._menu(
            f'本地相较数据库中缺失{len(unique_paths)}条文件记录，请问对这些文件记录要做何操作？',
            {
                'a': '【注意！】删除所有数据库中的相关文件记录',
                'b': '尝试从其他同目录的受管理物理位置复制这些文件到本地',
                'c': '单独询问每条文件记录',
            },
            {'ls': ('[写入文件路径（可选）]', '列出这些文件的目录路径 [写入指定的文件中]')},
            {
                'a': action_a,
                'b': action_b,
                'c': action_c,
            },
            {'ls': action_ls},
        )

    def _unique_db_records_query_each_action(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            path: str,
            record: FileRecord,
    ) -> bool:
        self._notify(path)
        abort = False

        def action_a():
            if record.file_record_id is None:
                raise CodingError('数据库中的文件记录中的文件id不应该为None')
            if record.md5 == FileRecord.EMPTY_MD5:
                if self._confirm('将删除文件记录在数据库中的记录，是否继续？'):
                    self.delete_file_records_safely([record])
            else:
                if self._confirm(
                        '该文件在数据库中没有MD5值记录，如果删除将无法自动检查是否还有相同内容的文件记录在数据库中，'
                        '是否删除该文件记录？'
                ):
                    self.delete_file_records([record])
            return True

        def action_b():
            self._unique_db_records_copy_from_others(
                repository_instance, instance_directory_path, [record]
            )
            return True

        def action_abort():
            nonlocal abort
            abort = True
            return True

        self._menu(
            '请问对上述冲突记录需要作何处理？',
            {
                'a': '【注意！】删除数据库中的该文件记录',
                'b': '尝试从其他同目录的受管理物理位置复制该文件到本地',
                'abort': '直接跳过逐个询问',
            },
            {},
            {
                'a': action_a,
                'b': action_b,
                'abort': action_abort,
            },
            {},
        )
        return abort

    def _unique_db_records_copy_from_others(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            records: List[FileRecord],
    ):
        other_dir_paths = []
        not_exist_path_names = []
        for name, other_instance in self.db.query_repository_instances(
                repository_instance.repository_name
        ).items():
            if name == repository_instance.instance_name:
                continue
            if other_instance.path is None or not exists(other_instance.path):
                not_exist_path_names.append(name)
                continue
            other_dir_paths.append(other_instance.path)
        if len(not_exist_path_names) > 0:
            def reset_paths():
                for instance_name in not_exist_path_names:
                    self.db.reset_repository_instance_path(
                        repository_instance.repository_name, instance_name
                    )
            self._transaction(reset_paths)

        found_file_paths, not_found_paths = self._find_file_in_other_managements(
            repository_instance, instance_directory_path, records
        )
        if len(found_file_paths) > 0:
            local_paths = sorted(list(found_file_paths.keys()))
            for local_real_path in local_paths:
                real_path = found_file_paths[local_real_path]
                self._notify(f'{real_path} -> {local_real_path}')
            if self._confirm('将执行上述文件的复制，是否继续？'):
                items = list(found_file_paths.items())
                for i, (local_real_path, real_path) in enumerate(items):
                    if exists(local_real_path):
                        raise CodingError(
                            f'复制文件的目标路径不应该存在文件：{local_real_path}，'
                            f'请检查是否是由于Windows默认路径不区分大小写造成的'
                        )
                    os.makedirs(dirname(local_real_path), exist_ok=True)
                    shutil.copy2(real_path, local_real_path)
                    self._progress(i + 1, len(items))
        if len(not_found_paths) > 0:
            for each in not_found_paths:
                self._notify(each)
            self._notify(
                '【注意！】：上述文件在本地目录中缺失但数据库中存在相应记录，'
                '而且无法在本机上的其他受管理的目录找到，请手动将这些文件复制到对应的本地目录下，'
                '或者接入有相关文件记录的设备并重新使用本程序管理'
            )

    def _find_file_in_other_managements(
            self,
            repository_instance: RepositoryInstance,
            instance_directory_path: str,
            records: List[FileRecord],
    ) -> Tuple[Dict[str, str], Set[str]]:
        other_dir_paths = self._get_valid_repository_instances_paths(
            repository_instance.repository_name,
            except_instance_names={repository_instance.instance_name},
        )
        found_file_paths, not_found_paths = {}, set()
        for record in records:
            path = self.db.query_file_record_split_path(record)
            found = self._find_single_file_in_repository_instance_paths(record, other_dir_paths)
            local_real_path = join(instance_directory_path, *path)
            if found is None:
                not_found_paths.add('/' + '/'.join(path))
            else:
                found_file_paths[local_real_path] = found
        return found_file_paths, not_found_paths

    # ------------------------------------------------------------------
    # 查重与去重
    # ------------------------------------------------------------------
    def query_redundant(self):
        self._ensure_initialized()
        self._process_common_size_file_records(self.db.query_common_size_without_md5_files())
        self._process_common_size_md5_file_records(self.db.query_common_md5_files())

    def query_redundant_groups(self):
        """返回（大小相同但无 md5 的分组, 大小与 md5 都相同的分组）。"""
        self._ensure_initialized()
        size_without_md5 = self.db.query_common_size_without_md5_files()
        size_md5 = classify_by_size_and_md5(self.db.query_common_md5_files())
        return size_without_md5, size_md5

    def compute_md5_for_file_records(
            self, records: List[FileRecord]
    ) -> Tuple[int, List[FileRecord]]:
        """为记录计算 md5 并入库，返回（成功数, 找不到物理实例的记录）。"""
        found_records, not_found_records = [], []
        total = len(records)
        for i, record in enumerate(records):
            instance = find_instance_for_record(self.db, record)
            if instance is None:
                not_found_records.append(record)
                continue
            record.md5 = instance.compute_file_record_md5(self.db.query_file_record_path(record))
            found_records.append(record)
            self._progress(i + 1, total)
        if found_records:
            self._transaction(self.db.update_file_records, file_records=found_records)
        return len(found_records), not_found_records

    def _process_common_size_file_records(self, size2records: Dict[int, List[FileRecord]]):
        if len(size2records) == 0:
            return
        all_records = [record for records in size2records.values() for record in records]

        def action_a():
            found_records, not_found_records = [], []
            for record in all_records:
                instance = find_instance_for_record(self.db, record)
                if instance is None:
                    not_found_records.append(record)
                    continue
                record.md5 = instance.compute_file_record_md5(
                    self.db.query_file_record_path(record)
                )
                found_records.append(record)
            if not_found_records:
                for record in not_found_records:
                    self._notify(self.db.query_file_record_path(record))
                self._choose('【注意！】上述文件无法找到对应的物理路径，按下回车以继续', [])
            if found_records:
                updated = self._transaction(self.db.update_file_records, file_records=found_records)
                self._notify(f'更新了{updated}条数据库记录')
            return True

        def action_ls(inputs):
            outputs = []
            for size, records in size2records.items():
                outputs.append(f'大小: {human_readable_size(size)}')
                for record in records:
                    outputs.append(self.db.query_file_record_path(record))
            self._handle_ls(inputs, outputs)
            return False

        self._menu(
            f'共有{len(size2records)}项文件记录至少与其他文件拥有相同的大小而且数据库中没有md5值。请问需要作何处理？',
            {'a': '计算md5值之后更新入数据库'},
            {'ls': ('[写入文件路径（可选）]', '列出这些文件的目录路径和大小 [写入指定的文件中]')},
            {'a': action_a},
            {'ls': action_ls},
        )

    def _process_common_size_md5_file_records(
            self,
            md5_to_file_records: Dict[str, List[FileRecord]],
    ):
        if len(md5_to_file_records) == 0:
            return
        size_md5_to_file_records = classify_by_size_and_md5(md5_to_file_records)

        def action_a():
            size_list = sorted(size_md5_to_file_records.keys(), reverse=True)
            for size in size_list:
                md5_dict = size_md5_to_file_records[size]
                for md5, records in md5_dict.items():
                    self._notify(f'大小: {human_readable_size(size)}，md5：{md5}')
                    options = [(record, self.db.query_file_record_path(record)) for record in records]
                    options.sort(key=lambda x: x[1])
                    self._notify('=' * 120)
                    for i, (_, hint) in enumerate(options):
                        self._notify(f'【{i}】{hint}')
                    self._notify('=' * 120)
                    keep_ids = set()
                    while True:
                        keep = self._choose(
                            '请选择您需要保留的文件记录：输入上述文件记录相应的数字，如果都不保留，输入-1'
                            '多个选择可用空格分隔，输入"skip"或者"s"可以跳过这次询问，输入abort结束询问：',
                            [],
                        )
                        try:
                            if keep == 'abort':
                                return True
                            elif keep == 'skip' or keep == 's':
                                keep_ids = set(list(range(len(records))))
                                break
                            elif keep == '-1':
                                break
                            for each in keep.split(' '):
                                each = int(each)
                                if not (0 <= each < len(records)):
                                    raise AssertionError
                                keep_ids.add(each)
                            break
                        except ValueError:
                            self._notify(f'无法识别输入：{keep}，请重新输入')
                        except AssertionError:
                            self._notify(f'请输入0至{len(records) - 1}的整数')
                    if len(keep_ids) == len(records):
                        continue
                    to_delete = []
                    self._notify('=' * 120)
                    for i, (record, hint) in enumerate(options):
                        if i not in keep_ids:
                            to_delete.append(record)
                        self._notify(
                            f'【{i}】{hint}' + (' 将被保留' if i in keep_ids else ' 将被删除')
                        )
                    self._notify('=' * 120)
                    if self._confirm('上述操作将会修改数据库，请确认'):
                        self.delete_file_records_safely(to_delete)
            return True

        def action_ls(inputs):
            outputs = []
            for size, md5_dict in size_md5_to_file_records.items():
                for md5, records in md5_dict.items():
                    outputs.append(f'大小: {human_readable_size(size)}，md5：{md5}')
                    for record in records:
                        outputs.append(self.db.query_file_record_path(record))
            self._handle_ls(inputs, outputs)
            return False

        self._menu(
            f'共有{len(size_md5_to_file_records)}项文件记录至少与其他文件拥有相同的大小和md5值。请问需要作何处理？',
            {'a': '列出相冲突的文件并询问保留哪条冲突的记录'},
            {'ls': ('[写入文件路径（可选）]', '列出这些文件的目录路径、大小和md5值 [写入指定的文件中]')},
            {'a': action_a},
            {'ls': action_ls},
        )

    # ------------------------------------------------------------------
    # 目录内文件是否已在库中的检查
    # ------------------------------------------------------------------
    @dataclass(frozen=True)
    class DirectoryExistencePlan:
        """目录检查计划：按大小先区分出「确定不在库」与「需要算 MD5 确认」两类。"""
        not_in_db_paths: List[str]
        collision_pairs: List[Tuple[str, FileRecord]]

    def query_directory_file_records_existence(
            self,
            path: str = '.',
            md5cache_path: str = '.lyl232fm/md5cache.log',
            in_db_path: str = '.lyl232fm/fr_in_db.log',
            not_in_db_path: str = '.lyl232fm/fr_not_in_db.log',
    ):
        self._ensure_initialized()
        plan = self.plan_directory_existence(path)
        compute_md5 = False
        if plan.collision_pairs:
            total = sum(record.size for _, record in plan.collision_pairs)
            compute_md5 = self._confirm(
                f'有{len(plan.collision_pairs)}个文件在数据库中存在相同大小的记录'
                f'（共{human_readable_size(total)}），是否计算MD5以确认是否重复？'
            )
        self.apply_directory_existence(
            plan, compute_md5, md5cache_path, in_db_path, not_in_db_path, path
        )

    def plan_directory_existence(self, path: str = '.') -> DirectoryExistencePlan:
        self._ensure_initialized()
        instance = RepositoryInstance('', '', abspath(path))
        records = instance.instance_file_records()
        db_sizes = self._database_file_sizes()
        not_in_db_paths: List[str] = []
        collision_pairs: List[Tuple[str, FileRecord]] = []
        for rel_path, record in records:
            if record.size in db_sizes:
                collision_pairs.append((rel_path, record))
            else:
                not_in_db_paths.append(rel_path)
        return self.DirectoryExistencePlan(
            not_in_db_paths=not_in_db_paths,
            collision_pairs=collision_pairs,
        )

    def _database_file_sizes(self) -> Set[int]:
        sizes: Set[int] = set()
        for record in self.db.all_file_records():
            if record.children_id or record.directory_file_record_id is None:
                continue
            sizes.add(record.size)
        return sizes

    def apply_directory_existence(
            self,
            plan: DirectoryExistencePlan,
            compute_md5: bool,
            md5cache_path: str,
            in_db_path: str,
            not_in_db_path: str,
            instance_path: str,
    ):
        instance = RepositoryInstance('', '', abspath(instance_path))
        os.makedirs(abspath(dirname(in_db_path)), exist_ok=True)
        os.makedirs(abspath(dirname(not_in_db_path)), exist_ok=True)

        with open(not_in_db_path, 'w', encoding='utf8') as not_in_db_file:
            for rel_path in plan.not_in_db_paths:
                not_in_db_file.write(f'{rel_path}\n')

        if not compute_md5 or not plan.collision_pairs:
            self._notify(f'未计算MD5：{len(plan.collision_pairs)}个文件与数据库中存在相同大小记录')
            return

        md5_cache = self._read_md5_cache(md5cache_path)
        os.makedirs(abspath(dirname(md5cache_path)), exist_ok=True)
        with open(in_db_path, 'w', encoding='utf8') as in_db_file:
            with open(not_in_db_path, 'a', encoding='utf8') as not_in_db_file:
                with open(md5cache_path, 'a+', encoding='utf8') as md5cache_file:
                    total = len(plan.collision_pairs)
                    for i, (rel_path, record) in enumerate(plan.collision_pairs):
                        if rel_path in md5_cache:
                            md5 = md5_cache[rel_path]
                        else:
                            md5 = instance.compute_file_record_md5(rel_path)
                            md5cache_file.write(f'{rel_path}\\{md5}\n')
                        self._progress(i + 1, total)
                        ids = self.db.query_file_record_ids_by_size_and_md5(record.size, md5)
                        if ids:
                            in_db_file.write(f'{rel_path}\n')
                        else:
                            not_in_db_file.write(f'{rel_path}\n')

        self._notify(f'在数据库中的文件记录已经写入：{in_db_path}')
        self._notify(f'不在数据库中的文件记录已经写入：{not_in_db_path}')

    def _read_md5_cache(self, md5cache_path: str) -> Dict[str, str]:
        cache: Dict[str, str] = {}
        if not exists(md5cache_path):
            return cache
        try:
            with open(md5cache_path, 'r', encoding='utf8') as file:
                for line in file:
                    line = line.strip()
                    if not line:
                        continue
                    path, md5 = line.split('\\', 1)
                    cache[path] = md5
        except Exception as e:
            raise RunTimeError(f'读取MD5缓存文件：{md5cache_path}失败，原因是{e}，请删除手动删除该文件')
        return cache

    # ------------------------------------------------------------------
    # 管理目录与文件系统辅助
    # ------------------------------------------------------------------
    def _get_repository_instance_from_path(
            self,
            path: str,
            repository_name: str | None,
            instance_name: str | None,
            allow_create: bool = True,
    ) -> RepositoryInstance:
        fm_dir = self._find_maintain_directory(path)
        if fm_dir is None:
            if not allow_create:
                raise OperationError(f'目标路径{path}不是受管理目录，请先使用mkins登记仓库实例')
            if repository_name is None:
                raise OperationError(f'仓库名字缺失，而且目标路径{path}不存在.lyl232fm文件夹，无法操作')
            if instance_name is None:
                raise OperationError(f'仓库实例名字缺失，而且目标路径{path}不存在.lyl232fm文件夹，无法操作')
            if not self.db.is_repository_exists(repository_name):
                raise OperationError(f'仓库名字{repository_name}并未被创建，无法关联，请使用mkrepo脚本创建该仓库')
            if self.db.is_repository_instance_exists(repository_name, instance_name):
                raise OperationError(f'仓库实例：{instance_name}已经存在，无法操作')
            self._write_repository_instance_info(path, repository_name, instance_name)
            return self._transaction(
                self._create_or_update_repository_instance,
                repository_name=repository_name,
                instance_name=instance_name,
                path=path,
            )

        path = dirname(fm_dir)
        try:
            info = self._load_instance_info(fm_dir)
        except (JSONDecodeError, FileNotFoundError):
            raise OperationError(
                f'该目录下存在由本程序维护的.lyl232fm文件夹：{fm_dir}，但无法读取出有效信息，请删除该.lyl232fm文件夹'
            )
        if (repository_name is not None and info['repository'] != repository_name) or (
                instance_name is not None and info['instance_name'] != instance_name
        ):
            repository_name = repository_name or 'None'
            instance_name = instance_name or 'None'
            raise OperationError(
                f'该目录属于仓库{info["repository"]}且实例为{info["instance_name"]}。'
                f'而不是指定的目录{repository_name}且管理标识为{instance_name}，无法操作'
            )
        repository_name, instance_name = (
            repository_name or info['repository'], instance_name or info['instance_name']
        )
        return self._transaction(
            self._create_or_update_repository_instance,
            repository_name=repository_name,
            instance_name=instance_name,
            path=path,
        )

    def _create_or_update_repository_instance(
            self, repository_name: str, instance_name: str, path: str
    ):
        try:
            if self.db.is_repository_instance_exists(repository_name, instance_name):
                if not self.db.update_repository_instance(repository_name, instance_name, path):
                    raise RunTimeError(f'更新仓库实例：{repository_name}/{instance_name}/{path} 失败！')
            else:
                if not self.db.new_repository_instance(repository_name, instance_name, path):
                    raise RunTimeError(f'创建仓库实例：{repository_name}/{instance_name}/{path} 失败！')
        except DataError:
            if not self.db.new_repository_instance(
                    repository_name=repository_name, instance_name=instance_name, path=path
            ):
                raise RunTimeError(f'创建仓库实例：{repository_name}/{instance_name}/{path} 失败！')
        return self.db.find_repository_instance(repository_name, instance_name)

    def _find_maintain_directory(self, path: str) -> str | None:
        current_path = abspath(path)
        while len(current_path) > 0 and exists(current_path):
            fm_dir = join(current_path, '.lyl232fm')
            if exists(fm_dir):
                return fm_dir
            next_path = dirname(current_path)
            if next_path == current_path:
                return None
            current_path = next_path
        return None

    @staticmethod
    def _load_instance_info(lyl232fm_dir) -> dict:
        info_file = join(lyl232fm_dir, 'info')
        with open(info_file, 'r', encoding='utf8') as file:
            return json.load(file)

    @staticmethod
    def _write_repository_instance_info(dir_path, repository_name: str, instance_name: str):
        fm_dir = join(dir_path, '.lyl232fm')
        try:
            os.makedirs(fm_dir, exist_ok=True)
            with open(join(fm_dir, 'info'), 'w', encoding='utf8') as file:
                json.dump({
                    'repository': repository_name,
                    'instance_name': instance_name,
                }, file, ensure_ascii=False, indent=2)
        except Exception as e:
            raise RunTimeError(f'创建本程序管理目录：{fm_dir}出错，具体异常为：\n{e}')

    def _get_valid_repository_instances_paths(
            self, repository_name: str, except_instance_names: Set[str]
    ) -> List[str]:
        other_dir_paths = []
        not_exist_path_repository = []
        for name, instance in self.db.query_repository_instances(repository_name).items():
            if name in except_instance_names:
                continue
            if instance.path is None or not exists(instance.path):
                not_exist_path_repository.append(name)
                continue
            other_dir_paths.append(instance.path)
        if len(not_exist_path_repository):
            def reset_paths():
                for name in not_exist_path_repository:
                    self.db.reset_repository_instance_path(repository_name, name)
            self._transaction(reset_paths)
        return other_dir_paths

    def _find_single_file_in_repository_instance_paths(
            self, record: FileRecord, repository_instance_paths: List[str]
    ) -> str | None:
        for instance_path in repository_instance_paths:
            record_path = self.db.query_file_record_split_path(record)
            path = join(instance_path, *record_path)
            if exists(path):
                return path
        return None

    def _remove_single_file(self, path: str) -> bool:
        if not self._confirm(f'将删除：{path}，是否继续？'):
            return False
        os.remove(path)
        dir_path = dirname(path)
        while exists(dir_path) and len(os.listdir(dir_path)) == 0:
            if not self._confirm(f'将删除空目录{dir_path}，是否继续？'):
                break
            os.rmdir(dir_path)
            dir_path = dirname(dir_path)
        return True

    def _check_empty_dir(self, path: str) -> bool:
        if not isdir(path):
            return False
        if len(os.listdir(path)) == 0:
            return True
        for each in os.listdir(path):
            file = join(path, each)
            if isdir(file) and self._check_empty_dir(file):
                return True
        return False

    def _remove_empty_dir(self, path: str) -> bool:
        if not exists(path):
            return False
        if len(os.listdir(path)) == 0:
            return True
        res = True
        for each in os.listdir(path):
            file = join(path, each)
            if isdir(file):
                if self._remove_empty_dir(file):
                    if self._confirm(f'将删除{file}，是否继续？'):
                        if len(os.listdir(file)) != 0:
                            raise CodingError('要删除的必须是空目录')
                        os.rmdir(file)
                    else:
                        res = False
                else:
                    res = False
            else:
                res = False
        return res
