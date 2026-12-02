from abc import ABCMeta, abstractmethod
from typing import List, Dict, Tuple

from base import Repository, RepositoryInstance, FileRecord, FileMove
from error import DataError
from .str_check import name_single_character_check


class Transaction(metaclass=ABCMeta):
    @abstractmethod
    def commit(self):
        """
        提交事务
        :return: None
        """

    @abstractmethod
    def rollback(self):
        """
        回滚事务
        :return: None
        """


class Database(metaclass=ABCMeta):
    @abstractmethod
    def begin_transaction(self) -> Transaction:
        """
        开始事务
        :return:
        """

    @abstractmethod
    def initialize_database(self):
        """
        数据库初始化
        :return: None
        """

    @abstractmethod
    def is_initialized(self) -> bool:
        """
        :return: 数据集是否已经初始化
        """

    @abstractmethod
    def close(self):
        """
        关闭与数据库的链接
        :return: None
        """

    @abstractmethod
    def delete_database(self):
        """
        高危操作，清空数据库
        :return: None
        """

    @abstractmethod
    def dump_database(self, directory_path: str):
        """
        导出数据库到指定目录
        :param directory_path: 输出目录，必须不存在
        """

    @abstractmethod
    def restore_database(self, directory_path: str):
        """
        从指定目录恢复数据库
        :param directory_path: 之前 dump_database 导出的目录
        """

    def new_repository(self, name: str, desc: str) -> bool:
        """
        创建一个新的需要管理的仓库，做基本检查之后调用_new_repository
        :param name: 仓库名，不能重复
        :param desc: 描述
        :return: 是否创建成功
        """
        if not self.repository_name_check(name):
            raise DataError(f'仓库名字：{name}是非法的')
        if not self.repository_desc_check(desc):
            raise DataError(f'仓库描述：{desc}是非法的')
        return self._new_repository(name, desc)

    @staticmethod
    def repository_name_check(name: str) -> bool:
        return name_single_character_check(name)

    @staticmethod
    def repository_desc_check(desc: str) -> bool:
        return isinstance(desc, str) and len(desc) > 0

    @abstractmethod
    def _new_repository(self, name: str, desc: str) -> bool:
        """
        创建一个新的需要管理的仓库实际实现函数
        :param name: 仓库名，不能重复
        :param desc: 描述
        :return: 是否创建成功
        """

    @abstractmethod
    def is_repository_exists(self, name: str) -> bool:
        """
        查询仓库是否存在
        :param name: 仓库名
        :return: 是否存在仓库
        """

    @abstractmethod
    def find_repository(self, name: str) -> Repository:
        """
        直接返回指定名字的仓库对象，如果不存在抛出异常
        :param name: 仓库名
        :return: 仓库对象
        """

    @abstractmethod
    def repositories(self) -> List[Repository]:
        """
        查询所有仓库
        :return: 仓库列表，如果没有返回空
        """

    @abstractmethod
    def delete_repository(self, name: str) -> bool:
        """
        删除一个仓库
        :param name: 仓库名称
        :return: 0表示删除不成功，1表示删除成功
        """

    @abstractmethod
    def query_repository_instances(self, repository_name: str) -> Dict[str, RepositoryInstance]:
        """
        一个仓库所关联的实例信息
        :param repository_name: 仓库名称
        :return: 没有时返回空列表
        """

    @abstractmethod
    def is_repository_instance_exists(self, repository_name: str, instance_name: str) -> bool:
        """
        :param repository_name: 仓库名字
        :param instance_name: 实例名称
        :return: 数据库中是否有相关记录
        """

    @abstractmethod
    def new_repository_instance(
            self,
            repository_name: str,
            instance_name: str,
            path: str
    ) -> bool:
        """
        写入仓库实例记录，要求不能存在相同的仓库名和仓库实例名，仓库必须存在
        :param repository_name: 仓库名字
        :param instance_name: 实例名称
        :param path: 指向该仓库实例的路径
        :return: 1表示操作成功，0表示操作失败
        """

    @abstractmethod
    def update_repository_instance(self, repository_name: str, instance_name: str, path: str) -> bool:
        """
        修改仓库实例记录，要求存在相同的仓库名和仓库实例名
        :param repository_name: 仓库名字
        :param instance_name: 实例名字
        :param path: 物理路径
        :return: 表示操作是否成功
        """

    @abstractmethod
    def reset_repository_instance_path(self, repository_name: str, instance_name: str) -> bool:
        """
        修改仓库实例记录，要求存在相同的仓库名和仓库实例名
        :param repository_name: 仓库名字
        :param instance_name: 实例名字
        :return: 表示操作是否成功
        """

    @abstractmethod
    def remove_repository_instance(self, repository_name: str, instance_name: str) -> bool:
        """
        删除一个仓库实例
        :param repository_name: 仓库名字
        :param instance_name: 实例名字
       :return: 表示操作是否成功
        """

    @abstractmethod
    def find_repository_instance(self, repository_name: str, instance_name: str) -> RepositoryInstance:
        """
        查询仓库实例，找不到就抛出异常
        :param repository_name: 仓库名字
        :param instance_name: 实例名字
        :return: 仓库实例数据
        """

    def new_file_records(self, repository_name: str, file_records: List[Tuple[str, FileRecord]]) -> int:
        """
        创建指定的文件记录
        :param repository_name: 文件记录所属的仓库名字
        :param file_records: (仓库内相对路径, 文件记录)列表
        :return: 插入的记录数
        """
        for _, record in file_records:
            if record.file_record_id is not None:
                raise DataError(f'将要创建的文件记录：{record}\n不能有指定的文件id')
        return self._write_new_file_records(repository_name, file_records)

    @abstractmethod
    def _write_new_file_records(self, repository_name: str, file_records: List[Tuple[str, FileRecord]]) -> int:
        """
        向数据库中写入指定的文件记录
        :param repository_name: 文件记录所属的仓库名字
        :param file_records: (仓库内相对路径, 文件记录)列表
        :return: 插入的记录数
        """

    @abstractmethod
    def update_file_records(self, file_records: List[FileRecord]) -> int:
        """
        更新文件记录
        :param file_records: 需要更新的文件记录
        :return: 更新的记录数
        """

    @abstractmethod
    def repository_file_records(self, repository_name: str) -> List[FileRecord]:
        """
        读取指定文件记录下的文件记录
        :param repository_name: 仓库名字
        :return: 数据库中的文件记录列表
        """

    @abstractmethod
    def delete_file_records(self, file_records: List[FileRecord]) -> int:
        """
        删除指定文件记录
        :param file_records: 文件记录
        :return: 删除的数量
        """

    @abstractmethod
    def all_file_records(self) -> List[FileRecord]:
        """
        获取所有文件记录
        :return: 数据库中的文件记录列表
        """

    @abstractmethod
    def query_common_size_without_md5_files(self) \
            -> Dict[int, List[FileRecord]]:
        """
        在所给的文件记录里查询所有拥有相同大小的缺失md5的文件记录
        :return: [size] -> [file_record]
        """

    @abstractmethod
    def query_common_md5_files(self) -> Dict[str, List[FileRecord]]:
        """
        查询所有拥有相同大小和md5的文件记录id
        :return: [md5] -> [file_record]
        """

    def file_record_path(self, record: FileRecord) -> str:
        """
        获取文件记录的仓库内相对路径
        :param record: 文件记录
        :return: 仓库内路径
        """

    @abstractmethod
    def find_in_file_path(
            self,
            file_record_property: str,
            keyword: str,
            repository_name: str | None = None
    ) -> List[FileRecord]:
        """
        在文件记录的指定字段中寻找指定关键字
        :param file_record_property: 文件记录的字段
        :param keyword: 关键字
        :param repository_name: 仓库名字，如果为空则不限制
        :return: 查询到的文件记录
        """

    @abstractmethod
    def query_file_record_ids_by_size_and_md5(
            self, size: int, md5: str, repository_name: str | None = None
    ) -> List[int]:
        """
        根据指定的md5值查询所有的文件记录id
        :param size: 指定的大小
        :param md5: 指定的md5值
        :param repository_name: 仓库名字
        :return: 文件记录的id列表
        """

    @abstractmethod
    def query_file_record_split_path(self, file_record: FileRecord) -> List[str]:
        """
        查询文件记录的分割后的路径
        :param file_record: 文件记录
        :return: 从仓库根到指定文件的每个目录的名字和文件的名字
        """

    @abstractmethod
    def file_moves(self) -> Dict[int, FileMove]:
        """
        查询所有文件移动指针
        :return: 旧文件记录ID -> 移动指针
        """

    @abstractmethod
    def new_file_move(
            self,
            old_file_record_id: int,
            new_file_record_id: int,
            confirmed: bool,
    ) -> bool:
        """
        新增一条文件移动指针
        :param old_file_record_id: 旧文件记录ID
        :param new_file_record_id: 新文件记录ID
        :param confirmed: 指针是否确定
        :return: 是否创建成功
        """

    @abstractmethod
    def update_file_move_confirmation(self, old_file_record_id: int, confirmed: bool) -> bool:
        """
        更新文件移动指针的确定状态
        :param old_file_record_id: 旧文件记录ID
        :param confirmed: 新的确定状态
        :return: 是否更新成功
        """

    @abstractmethod
    def find_final_file_record_id(self, file_record_id: int) -> int:
        """
        沿着移动链表找到末端文件记录ID
        :param file_record_id: 起始文件记录ID
        :return: 链尾文件记录ID
        """

    def query_file_record_path(self, file_record: FileRecord) -> str:
        """
        查询文件记录完整路径
        :param file_record: 文件记录
        :return: 字符串路径
        """
        return '/' + self.file_record_path(file_record)
