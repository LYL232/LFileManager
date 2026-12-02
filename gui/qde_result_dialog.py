"""检查目录（qde）结果的展示对话框。"""

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QDialog,
    QHeaderView,
    QLabel,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)


class QdeResultDialog(QDialog):
    """用三个自适应表格展示 qde 的三个输出文件。"""

    def __init__(self, in_db_path, not_in_db_path, parent=None):
        super().__init__(parent)
        self.setWindowTitle('检查目录结果')
        self.resize(760, 640)

        layout = QVBoxLayout(self)
        splitter = QSplitter(Qt.Orientation.Horizontal)

        self.in_db_table = self._build_table(['路径'], 0)
        self.not_in_db_table = self._build_table(['路径'], 0)

        splitter.addWidget(self._wrap('在数据库中的文件', self.in_db_table))
        splitter.addWidget(self._wrap('不在数据库中的文件', self.not_in_db_table))

        layout.addWidget(splitter)

        self._load_path_lines(in_db_path, self.in_db_table)
        self._load_path_lines(not_in_db_path, self.not_in_db_table)

    def _build_table(self, headers, stretch_column):
        table = QTableWidget(0, len(headers))
        table.setHorizontalHeaderLabels(headers)
        table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        header = table.horizontalHeader()
        for column in range(len(headers)):
            mode = (
                QHeaderView.ResizeMode.Stretch
                if column == stretch_column
                else QHeaderView.ResizeMode.ResizeToContents
            )
            header.setSectionResizeMode(column, mode)
        return table

    def _wrap(self, title, table):
        widget = QWidget()
        layout = QVBoxLayout(widget)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(QLabel(title))
        layout.addWidget(table)
        return widget

    def _load_path_lines(self, path, table):
        table.setRowCount(0)
        lines = self._read_lines(path)
        table.setRowCount(len(lines))
        for row, line in enumerate(lines):
            table.setItem(row, 0, QTableWidgetItem(line))

    @staticmethod
    def _read_lines(path):
        try:
            with open(path, 'r', encoding='utf-8') as file:
                return [line.strip() for line in file if line.strip()]
        except FileNotFoundError:
            return []
