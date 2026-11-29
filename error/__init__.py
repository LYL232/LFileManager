class BaseError(Exception):
    """项目自定义异常的基类。"""


class ArgumentError(BaseError):
    pass


class CodingError(BaseError):
    pass


class OperationError(BaseError):
    pass


class DataError(BaseError):
    pass


class RunTimeError(BaseError):
    pass
