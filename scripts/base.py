from abc import abstractmethod, ABCMeta
from typing import Union, List, Dict, Tuple, Callable, Iterable
from os.path import exists
from tqdm import tqdm

from database import Database
from backend import load_database_config, open_database
from backend.application import FileManagerApp, Option, human_readable_size as _human_readable_size
from error import ArgumentError, CodingError, OperationError
from base import FileRecord


def _normalize_input(text: str) -> str:
    """去掉输入两端的空白和 BOM，避免管道等自动化场景下误判。"""
    return text.strip().strip('\ufeff').strip()


class BaseScript(metaclass=ABCMeta):
    """
    脚本类：实现__call__方法并返回一个整数
    """

    def __init__(self, *args, **kwargs):
        self.base_args = args
        self.base_kwargs = kwargs

    @abstractmethod
    def __call__(self, *args, **kwargs) -> int:
        pass

    @classmethod
    def check_empty_args(cls, *args, **kwargs) -> bool:
        """
        检查位置参数args是否为空
        :param args: 位置参数
        :param kwargs: 名字参数
        :return: 是否为空
        """
        if len(args) != 0 or len(kwargs) != 0:
            raise ArgumentError(f'{cls.__name__}收到了额外的运行参数：{args}, {kwargs}')
        return True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    @staticmethod
    def input_query(prompt: str):
        inputs = _normalize_input(input(f'{prompt}\n输入"yes"，"y"，"是"确认执行该动作，其他输入将被视为不执行：'))
        return inputs in ('y', 'yes', '是')

    @staticmethod
    def human_readable_size(byte_size: int) -> str:
        return _human_readable_size(byte_size)

    @staticmethod
    def write_or_output_lines_to_file(lines: Iterable[str], path: str | None = None):
        """
        将字符串列表输出到指定文件或者标准输出中
        :param lines: 字符串列表
        :param path: 写入的文件路径，如果为None则视为输出到控制台
        :return: None
        """
        if path is None:
            for each in lines:
                print(each)
            return
        if exists(path):
            raise OperationError(f'ls 将要输出的文件：{path}已经存在')
        try:
            with open(path, 'w', encoding='utf8') as file:
                for each in lines:
                    file.write(f'{each}\n')
            print(f'已写入{path}')
        except Exception as e:
            raise OperationError(f'无法写入文件：{path}，原因是：{e}')

class DataBaseScript(BaseScript, metaclass=ABCMeta):
    def __init__(self, database_config: Union[str, dict], *args, database: Database | None = None, **kwargs):
        super().__init__(*args, **kwargs)
        database_config = load_database_config(database_config)
        if not isinstance(database_config, dict):
            raise CodingError('database_config 配置必须是字典')
        self.database_config = database_config
        self._db = database

    @property
    def db(self) -> Database:
        if self._db is None:
            raise CodingError(
                f'请使用 with as 语法使用类{self.__class__.__name__}或者在构造时传入Database对象'
            )
        return self._db

    @property
    def app(self) -> FileManagerApp:
        return FileManagerApp(self.db, TerminalCallbacks())

    def __enter__(self):
        self._db = open_database(self.database_config)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.db.close()

    @classmethod
    def query_actions(
            cls,
            prompt: str,
            exact_response_actions: Dict[str, Tuple[str, Callable]] | None = None,
            cmd_response_actions: Dict[str, Tuple[str, str, Callable]] | None = None
    ):
        """
        询问用户并根据回应执行动作
        :param prompt: 提示
        :param exact_response_actions:
            根据回应应该做的动作，要求精确匹配，动作是一个不接收任何参数，返回布尔值的函数，返回True表示退出询问，否则继续询问
            [输入] -> (动作说明，动作函数)
        :param cmd_response_actions:
            根据回应应该做的动作，命令式的回应，以字典键作为开头进行匹配，动作是一个接收字符串，返回布尔值的函数，返回True表示退出询问，否则继续询问
            [输入] -> (参数说明，动作说明，动作函数)
        :return:
        """
        exact_response_actions = exact_response_actions or {}
        cmd_response_actions = cmd_response_actions or {}
        if len(exact_response_actions) + len(cmd_response_actions) == 0:
            raise CodingError('请至少给一个回应动作')
        skip_action = ('无视该询问', cls._query_action_skip)
        exact_response_actions.update(s=skip_action, skip=skip_action)

        # 生成提示
        action_keys_hint = {}
        for key in sorted(list(exact_response_actions.keys())):
            hint, action = exact_response_actions[key]
            a_id = id(action)
            keys_hint = action_keys_hint.get(a_id, ([], None, hint))
            keys_hint[0].append(key)
            action_keys_hint[a_id] = keys_hint
        for key in sorted(list(cmd_response_actions.keys())):
            args_hint, hint, action = cmd_response_actions[key]
            a_id = id(action)
            keys_hint = action_keys_hint.get(a_id, ([], args_hint, hint))
            keys_hint[0].append(key)
            action_keys_hint[a_id] = keys_hint
        keys_hints = []
        for key_list, args_hint, hint in action_keys_hint.values():
            key_list.sort()
            keys_hints.append((key_list, args_hint, hint))
        keys_hints.sort(key=lambda x: x[0][0])
        for key_list, args_hint, hint in keys_hints:
            prompt += f'\n{" ".join(key_list)} {args_hint or ""}: {hint}'
        prompt += '\n其他输入将被视为无效输入并将继续询问\n'
        prompt = '=' * 120 + '\n【询问】：' + prompt + '=' * 120 + '\nlyl232fm:'

        while True:
            inputs = _normalize_input(input(prompt))
            prompt = 'lyl232fm:'
            _, action = exact_response_actions.get(inputs, (None, None))
            if action is not None:
                if action():
                    break
                else:
                    continue
            for cmd, (_, _, act) in cmd_response_actions.items():
                if inputs.startswith(cmd):
                    action = act
                    break
            if action is not None:
                if action(inputs):
                    break
                else:
                    continue
            prompt = '无法识别该命令，请重新输入：'
        return inputs

    @staticmethod
    def _query_action_skip():
        """
        根据用户回答执行动作：跳过 是个空函数
        :return: True
        """
        return True

    def file_record_output_lines(self, file_records: List[FileRecord]) -> List[str]:
        """
        将文件记录转换成对应的输出字符串列表
        :param file_records:
        :return: 字符串列表
        """
        outputs = []
        for record in file_records:
            path = self.db.query_file_record_path(record)[1:]
            outputs.append(f'{path}\t{self.human_readable_size(record.size)}\t{record.modified_date}')
        return outputs


class TerminalCallbacks:
    """把 backend 的回调协议接到终端上，供 CLI 前端复用。"""

    def confirm(self, message: str) -> bool:
        return BaseScript.input_query(message)

    def notify(self, message: str) -> None:
        print(message)

    def choose(self, prompt: str, options: Iterable[Option]) -> str:
        options = list(options)
        if not options:
            return _normalize_input(input(prompt))
        exact_actions = {}
        cmd_actions = {}
        for option in options:
            if option.args_hint is not None:
                cmd_actions[option.key] = (
                    option.args_hint,
                    option.hint,
                    lambda _inputs, _key=option.key: True,
                )
            else:
                exact_actions[option.key] = (option.hint, lambda _key=option.key: True)
        return DataBaseScript.query_actions(prompt, exact_actions, cmd_actions)

    def progress(self, done: int, total: int) -> bool:
        if total <= 0:
            return True
        if not hasattr(self, '_tqdm_bar') or self._tqdm_bar is None:
            self._tqdm_bar = tqdm(total=total, desc='处理中')
        self._tqdm_bar.n = min(done, total)
        self._tqdm_bar.refresh()
        if done >= total:
            self._tqdm_bar.close()
            self._tqdm_bar = None
        return True
