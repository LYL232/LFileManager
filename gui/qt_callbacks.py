"""把 backend 的回调协议接到 Qt 界面。"""

from PySide6.QtCore import QObject, Signal


class GuiCallbacks(QObject):
    """GUI 回调实现。

    GUI 侧不使用同步的 confirm/choose（交互由专门对话框完成），
    只通过信号向外转发 notify 与 progress。
    """

    progress_changed = Signal(int, int)
    notify_requested = Signal(str)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.cancelled = False

    def notify(self, message: str) -> None:
        self.notify_requested.emit(message)

    def progress(self, done: int, total: int) -> bool:
        self.progress_changed.emit(done, total)
        return not self.cancelled

    def confirm(self, message: str) -> bool:
        raise NotImplementedError('GUI 不支持同步 confirm 回调，请在界面上单独确认')

    def choose(self, prompt: str, options) -> str:
        raise NotImplementedError('GUI 不支持同步 choose 回调，请使用专门的交互对话框')
