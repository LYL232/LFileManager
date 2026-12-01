"""常规的脚本：CLI 前端，具体业务逻辑已迁至 backend.application。"""

import os

from scripts import DataBaseScript


class MakeDirectoryScript(DataBaseScript):
    def __call__(self, name: str, desc: str, *args) -> int:
        self.check_empty_args(*args)
        self.app.create_repository(name, desc)
        return 0


class RemoveRepositoryScript(DataBaseScript):
    def __call__(self, name: str, *args) -> int:
        self.check_empty_args(*args)
        self.app.remove_repository(name)
        return 0


class QueryRepositoryScript(DataBaseScript):
    def __call__(self, name: str | None = None, *args) -> int:
        self.check_empty_args(*args)
        if name is None:
            for directory in self.app.list_repositories():
                print(f'仓库：{directory.name}，描述：{directory.desc}')
        else:
            for inst_name, instance in self.app.list_repository_instances(name).items():
                if instance.path is not None and os.path.exists(instance.path):
                    print(f'实例：{inst_name}，路径：{instance.path}')
                else:
                    path = '无' if instance.path is None else instance.path
                    print(f'实例：{inst_name}，路径：{path}（不存在）')
        return 0


class MakeRepositoryInstanceScript(DataBaseScript):
    def __call__(
            self,
            path: str = '.',
            repository_name: str | None = None,
            instance_name: str | None = None,
            *args, **kwargs
    ) -> int:
        self.check_empty_args(*args)
        self.app.create_repository_instance(path, repository_name, instance_name)
        return 0


class SyncRepositoryInstanceScript(DataBaseScript):
    def __call__(
            self,
            path: str = '.',
            repository_name: str | None = None,
            instance_name: str | None = None,
            *args, **kwargs
    ) -> int:
        self.check_empty_args(*args)
        self.app.sync_instance(path, repository_name, instance_name)
        return 0


class CancelManagementScript(DataBaseScript):
    def __call__(self, tag: str, *args) -> int:
        self.check_empty_args(*args)
        return self.app.cancel_management(tag)


class QueryFileRecordScript(DataBaseScript):
    def __call__(self, name: str | None = None, write_path: str | None = None, *args) -> int:
        self.check_empty_args(*args)
        outputs = self.file_record_output_lines(self.app.repository_file_records(name))
        self.write_or_output_lines_to_file(outputs, write_path)
        return 0


class QueryRedundantFileScript(DataBaseScript):
    def __call__(self, *args) -> int:
        self.check_empty_args(*args)
        self.app.query_redundant()
        return 0


class QuerySizeScript(DataBaseScript):
    def __call__(self, name: str | None = None, *args) -> int:
        self.check_empty_args(*args)
        print(self.app.query_size(name))
        return 0


class FindInNameScript(DataBaseScript):
    def __call__(self, keyword: str, write_path: str | None = None, *args) -> int:
        self.check_empty_args(*args)
        outputs = self.file_record_output_lines(self.app.find_in_name(keyword))
        self.write_or_output_lines_to_file(outputs, write_path)
        return 0


class FindInSuffixScript(DataBaseScript):
    def __call__(self, keyword: str, write_path: str | None = None, *args) -> int:
        self.check_empty_args(*args)
        outputs = self.file_record_output_lines(self.app.find_in_suffix(keyword))
        self.write_or_output_lines_to_file(outputs, write_path)
        return 0


class QueryDirectoryFileRecordsExistenceScript(DataBaseScript):
    def __call__(
            self,
            path: str = '.',
            md5cache_path: str = '.lyl232fm/md5cache.log',
            in_db_path: str = '.lyl232fm/fr_in_db.log',
            not_in_db_path: str = '.lyl232fm/fr_not_in_db.log',
            *args
    ) -> int:
        self.check_empty_args(*args)
        self.app.query_directory_file_records_existence(
            path, md5cache_path, in_db_path, not_in_db_path
        )
        return 0
