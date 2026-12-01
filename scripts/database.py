"""数据库维护脚本：CLI 前端，具体业务逻辑已迁至 backend.application。"""

from scripts import DataBaseScript


class InitializeDataBaseScript(DataBaseScript):
    def __call__(self, dumped_data_path: str | None = None, *args) -> int:
        self.check_empty_args(*args)
        self.app.initialize_database(dumped_data_path)
        return 0


class ClearDataBaseScript(DataBaseScript):
    def __call__(self, *args) -> int:
        self.check_empty_args(*args)
        self.app.clear_database()
        return 0


class DumpDatabaseScript(DataBaseScript):
    def __call__(self, out_dir: str, *args) -> int:
        self.check_empty_args(*args)
        self.app.dump_database(out_dir)
        return 0
