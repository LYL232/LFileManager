"""
数据库维护脚本
"""
import os
from os.path import join, exists, abspath, dirname
from scripts import DataBaseScript
from base import FileRecord, Repository, RepositoryInstance
from error import RunTimeError, OperationError


class InitializeDataBaseScript(DataBaseScript):
    """
    初始化数据库脚本
    """

    def __call__(self, dumped_data_path: str = None, *args) -> int:
        self.check_empty_args(*args)
        self.db.initialize_database()
        if dumped_data_path is None or not exists(dumped_data_path):
            return 0
        print(f'正在从{dumped_data_path}读取备份的数据')
        self.db.restore_database(dumped_data_path)
        print('恢复完成')
        return 0


class ClearDataBaseScript(DataBaseScript):
    """
    清空数据库脚本：高危操作
    """

    def __call__(self, *args) -> int:
        self.check_empty_args(*args)
        dump_script = DumpDatabaseScript(database_config=self.database_config, database=self.db)
        if not self.input_query('您将删除本程序需要的所有数据表，是否继续？'):
            print('已取消')
            return 0
        while True:
            inputs = input(
                '在删除前，将会导出所有数据到一个目录，请指定那个目录，并且确认那个目录不存在，默认为当前目录的.lyl232fm/dumped_data\n'
                'lyl232fm:'
            ).strip()
            if inputs == '':
                inputs = join(abspath('.'), '.lyl232fm')
                os.makedirs(inputs, exist_ok=True)
                inputs = join(inputs, 'dumped_data')
            if exists(inputs):
                print(f'路径{inputs}已经存在，请重新输入。')
                continue
            dir_path = abspath(dirname(inputs))
            if not exists(dir_path):
                os.makedirs(dir_path, exist_ok=True)
            dump_script(inputs)
            break
        self.db.delete_database()
        return 0


class DumpDatabaseScript(DataBaseScript):
    def __call__(self, out_dir: str, *args):
        self.check_empty_args(*args)
        if exists(out_dir):
            raise OperationError(f'输出目录{out_dir}必须为空。')
        self.db.dump_database(out_dir)
        print(f'数据已写入{out_dir}')
