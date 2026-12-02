"""后台任务执行辅助。"""

from PySide6.QtCore import QObject, QThread, Signal


class Worker(QObject):
    """在独立线程里运行一个函数，并把结果或异常通过信号送回主线程。"""

    finished = Signal(object)
    failed = Signal(str)

    def __init__(self, fn):
        super().__init__()
        self.fn = fn
        self._thread = QThread()
        self.moveToThread(self._thread)
        self._thread.started.connect(self._run)
        self.finished.connect(self._thread.quit)
        self.failed.connect(self._thread.quit)
        self._thread.finished.connect(self.deleteLater)
        self._thread.finished.connect(self._thread.deleteLater)

    def start(self):
        self._thread.start()

    def _run(self):
        try:
            result = self.fn()
            self.finished.emit(result)
        except Exception as e:
            self.failed.emit(str(e))
