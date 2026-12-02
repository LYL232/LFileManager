"""查重去重对话框。"""

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QDialog,
    QHeaderView,
    QHBoxLayout,
    QMessageBox,
    QProgressDialog,
    QPushButton,
    QTabWidget,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from backend.application import human_readable_size

from .workers import Worker


class RedundantDialog(QDialog):
    """按大小/MD5 分组展示重复记录，勾选要删除的记录。"""

    def __init__(self, app, parent=None):
        super().__init__(parent)
        self.app = app
        self._worker = None
        self._progress_dialog = None
        self._records_by_id = {}
        self.setWindowTitle('查重去重 (qrf)')
        self.resize(900, 560)

        layout = QVBoxLayout(self)
        self.tabs = QTabWidget()
        layout.addWidget(self.tabs)

        self.size_tab = QWidget()
        self.size_layout = QVBoxLayout(self.size_tab)
        self.size_table = QTableWidget(0, 2)
        self.size_table.setHorizontalHeaderLabels(['大小', '路径'])
        self.size_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        size_header = self.size_table.horizontalHeader()
        size_header.setSectionResizeMode(0, QHeaderView.ResizeMode.ResizeToContents)
        size_header.setSectionResizeMode(1, QHeaderView.ResizeMode.Stretch)
        self.size_layout.addWidget(self.size_table)
        size_buttons = QWidget()
        size_buttons_layout = QHBoxLayout(size_buttons)
        self.compute_md5_button = QPushButton('为这些记录计算 MD5')
        self.compute_md5_button.clicked.connect(self._compute_md5)
        size_buttons_layout.addWidget(self.compute_md5_button)
        size_buttons_layout.addStretch(1)
        self.size_layout.addWidget(size_buttons)
        self.tabs.addTab(self.size_tab, '同大小未计算 MD5')

        self.md5_tab = QWidget()
        self.md5_layout = QVBoxLayout(self.md5_tab)
        self.md5_table = QTableWidget(0, 4)
        self.md5_table.setHorizontalHeaderLabels(['勾选删除', '大小', 'MD5', '路径'])
        self.md5_table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        md5_header = self.md5_table.horizontalHeader()
        md5_header.setSectionResizeMode(0, QHeaderView.ResizeMode.ResizeToContents)
        md5_header.setSectionResizeMode(1, QHeaderView.ResizeMode.ResizeToContents)
        md5_header.setSectionResizeMode(2, QHeaderView.ResizeMode.ResizeToContents)
        md5_header.setSectionResizeMode(3, QHeaderView.ResizeMode.Stretch)
        self.md5_layout.addWidget(self.md5_table)
        md5_buttons = QWidget()
        md5_buttons_layout = QHBoxLayout(md5_buttons)
        self.delete_button = QPushButton('删除勾选记录')
        self.delete_button.clicked.connect(self._delete_checked)
        md5_buttons_layout.addWidget(self.delete_button)
        md5_buttons_layout.addStretch(1)
        self.md5_layout.addWidget(md5_buttons)
        self.tabs.addTab(self.md5_tab, '完全重复（MD5）')

        close_button = QPushButton('关闭')
        close_button.clicked.connect(self.accept)
        bottom = QWidget()
        bottom_layout = QHBoxLayout(bottom)
        bottom_layout.addStretch(1)
        bottom_layout.addWidget(close_button)
        layout.addWidget(bottom)

        self.refresh()

    def refresh(self):
        try:
            size_without_md5, size_md5 = self.app.query_redundant_groups()
        except Exception as e:
            QMessageBox.critical(self, '错误', str(e))
            return
        self._populate_size_tab(size_without_md5)
        self._populate_md5_tab(size_md5)

    def _populate_size_tab(self, size_without_md5):
        self.size_table.setRowCount(0)
        for size in sorted(size_without_md5, reverse=True):
            for record in size_without_md5[size]:
                row = self.size_table.rowCount()
                self.size_table.insertRow(row)
                self.size_table.setItem(row, 0, QTableWidgetItem(human_readable_size(size)))
                path_item = QTableWidgetItem(self.app.db.query_file_record_path(record))
                path_item.setData(Qt.ItemDataRole.UserRole, record.file_record_id)
                self.size_table.setItem(row, 1, path_item)
        self.compute_md5_button.setEnabled(self.size_table.rowCount() > 0)

    def _populate_md5_tab(self, size_md5):
        self._records_by_id = {}
        self.md5_table.setRowCount(0)
        for size in sorted(size_md5, reverse=True):
            for md5 in size_md5[size]:
                for record in size_md5[size][md5]:
                    self._records_by_id[record.file_record_id] = record
                    row = self.md5_table.rowCount()
                    self.md5_table.insertRow(row)
                    check_item = QTableWidgetItem()
                    check_item.setFlags(
                        Qt.ItemFlag.ItemIsUserCheckable | Qt.ItemFlag.ItemIsEnabled
                    )
                    check_item.setCheckState(Qt.CheckState.Unchecked)
                    self.md5_table.setItem(row, 0, check_item)
                    self.md5_table.setItem(row, 1, QTableWidgetItem(human_readable_size(size)))
                    self.md5_table.setItem(row, 2, QTableWidgetItem(md5))
                    path_item = QTableWidgetItem(self.app.db.query_file_record_path(record))
                    path_item.setData(Qt.ItemDataRole.UserRole, record.file_record_id)
                    self.md5_table.setItem(row, 3, path_item)
        self.delete_button.setEnabled(self.md5_table.rowCount() > 0)

    def _compute_md5(self):
        records = []
        for row in range(self.size_table.rowCount()):
            record_id = self.size_table.item(row, 1).data(Qt.ItemDataRole.UserRole)
            record = self._find_record(record_id)
            if record is not None:
                records.append(record)
        if not records:
            return

        self.app.callbacks.cancelled = False
        self._progress_dialog = QProgressDialog('正在计算 MD5...', '取消', 0, 100, self)
        self._progress_dialog.setWindowModality(Qt.WindowModality.WindowModal)
        self._progress_dialog.setAutoClose(False)
        self._progress_dialog.setAutoReset(False)

        self.app.callbacks.progress_changed.connect(self._on_compute_progress)
        self._progress_dialog.canceled.connect(
            lambda: setattr(self.app.callbacks, 'cancelled', True)
        )
        worker = Worker(lambda: self.app.compute_md5_for_file_records(records))
        worker.finished.connect(self._on_compute_done)
        worker.failed.connect(self._on_compute_failed)
        self._worker = worker
        self._progress_dialog.show()
        worker.start()

    def _on_compute_progress(self, done, total):
        if total > 0:
            self._progress_dialog.setMaximum(total)
            self._progress_dialog.setValue(done)
        self._progress_dialog.setLabelText(f'{done}/{total}')

    def _on_compute_done(self, result):
        self.app.callbacks.progress_changed.disconnect(self._on_compute_progress)
        self._progress_dialog.close()
        self._progress_dialog = None
        found, not_found = result
        QMessageBox.information(
            self, '完成',
            f'已计算 {found} 条 MD5；{len(not_found)} 条无法找到物理实例'
        )
        self.refresh()

    def _on_compute_failed(self, message):
        self.app.callbacks.progress_changed.disconnect(self._on_compute_progress)
        self._progress_dialog.close()
        self._progress_dialog = None
        QMessageBox.critical(self, '错误', message)

    def _delete_checked(self):
        records = []
        for row in range(self.md5_table.rowCount()):
            item = self.md5_table.item(row, 0)
            if item is not None and item.checkState() == Qt.CheckState.Checked:
                record_id = self.md5_table.item(row, 3).data(Qt.ItemDataRole.UserRole)
                record = self._records_by_id.get(record_id)
                if record is not None:
                    records.append(record)
        if not records:
            QMessageBox.information(self, '提示', '请先勾选要删除的记录')
            return
        if QMessageBox.question(
                self, '删除记录', f'将删除 {len(records)} 条数据库记录，是否继续？'
        ) != QMessageBox.StandardButton.Yes:
            return
        try:
            safe, unsafe = self.app.safe_delete_file_records(records)
            if unsafe:
                if QMessageBox.question(
                        self, '无备份警告',
                        f'其中 {len(unsafe)} 条记录在数据库中没有相同内容的备份，删除后无法恢复，是否仍要删除？'
                ) != QMessageBox.StandardButton.Yes:
                    return
            self.app.delete_file_records(records)
            QMessageBox.information(self, '完成', f'已删除 {len(records)} 条记录')
            self.refresh()
        except Exception as e:
            QMessageBox.critical(self, '错误', str(e))

    def _find_record(self, record_id):
        if record_id in self._records_by_id:
            return self._records_by_id[record_id]
        for record in self.app.db.all_file_records():
            if record.file_record_id == record_id:
                return record
        return None
