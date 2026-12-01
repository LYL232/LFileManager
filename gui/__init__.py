"""GUI 前端模块。

GUI 与 scripts（命令行前端）并列，二者都通过 backend 模块实现相同的功能。
使用 ``python -m gui`` 启动图形界面。
"""

from .main_window import MainWindow

__all__ = ['MainWindow']
