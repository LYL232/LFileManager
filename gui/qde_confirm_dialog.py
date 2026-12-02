"""检查目录时确认是否计算 MD5 的对话框。"""

from PySide6.QtWidgets import (
    QDialog,
    QDialogButtonBox,
    QHeaderView,
    QLabel,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
)

from backend.application import human_readable_size


class QdeConfirmDialog(QDialog):
    def __init__(self, collision_pairs, parent=None):
        super().__init__(parent)
        self.setWindowTitle('计算MD5确认')
        self.resize(720, 480)

        layout = QVBoxLayout(self)
        layout.addWidget(QLabel(
            f'有 {len(collision_pairs)} 个文件与数据库中存在相同大小的记录，是否计算MD5以确认是否重复？'
        ))

        table = QTableWidget(len(collision_pairs), 2)
        table.setHorizontalHeaderLabels(['路径', '大小'])
        table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        header = table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        header.setSectionResizeMode(1, QHeaderView.ResizeMode.ResizeToContents)
        for row, (path, record) in enumerate(collision_pairs):
            table.setItem(row, 0, QTableWidgetItem(path))
            table.setItem(row, 1, QTableWidgetItem(human_readable_size(record.size)))
        layout.addWidget(table)

        buttons = QDialogButtonBox()
        buttons.addButton('计算MD5', QDialogButtonBox.ButtonRole.AcceptRole)
        buttons.addButton('不计算', QDialogButtonBox.ButtonRole.RejectRole)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)
