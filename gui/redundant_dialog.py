"""查重去重对话框。"""

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QCheckBox,
    QDialog,
    QHeaderView,
    QHBoxLayout,
    QLabel,
    QMessageBox,
    QProgressDialog,
    QPushButton,
    QScrollArea,
    QTabWidget,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from backend.application import human_readable_size

from .workers import Worker


class RedundantDialog(QDialog):
    """按大小/MD5 分组展示重复记录，每个大小组使用独立表格。"""

    def __init__(self, app, parent=None):
        super().__init__(parent)
        self.app = app
        self._worker = None
        self._progress_dialog = None
        self._records_by_id = {}
        self.size_groups = []
        self.md5_tables = []
        self.setWindowTitle('查重去重 (qrf)')
        self.resize(900, 560)

        layout = QVBoxLayout(self)
        self.tabs = QTabWidget()
        layout.addWidget(self.tabs)

        self.size_tab = QWidget()
        self.size_layout = QVBoxLayout(self.size_tab)
        self.size_scroll = QScrollArea()
        self.size_scroll.setWidgetResizable(True)
        self.size_layout.addWidget(self.size_scroll, 1)
        size_buttons = QWidget()
        size_buttons_layout = QHBoxLayout(size_buttons)
        self.compute_md5_button = QPushButton('为勾选的组计算 MD5')
        self.compute_md5_button.clicked.connect(self._compute_md5)
        size_buttons_layout.addWidget(self.compute_md5_button)
        size_buttons_layout.addStretch(1)
        self.size_layout.addWidget(size_buttons)
        self.tabs.addTab(self.size_tab, '同大小未计算 MD5')

        self.md5_tab = QWidget()
        self.md5_layout = QVBoxLayout(self.md5_tab)
        self.md5_scroll = QScrollArea()
        self.md5_scroll.setWidgetResizable(True)
        self.md5_layout.addWidget(self.md5_scroll, 1)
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
        self.size_groups = []
        container = QWidget()
        layout = QVBoxLayout(container)
        layout.setContentsMargins(0, 0, 0, 0)

        for size in sorted(size_without_md5, reverse=True):
            records = size_without_md5[size]
            checkbox = QCheckBox(f'大小：{human_readable_size(size)}（{len(records)} 条）')
            font = checkbox.font()
            font.setBold(True)
            checkbox.setFont(font)
            checkbox.setChecked(True)
            checkbox.toggled.connect(self._update_compute_button)
            checkbox_wrapper = QWidget()
            checkbox_wrapper_layout = QHBoxLayout(checkbox_wrapper)
            checkbox_wrapper_layout.setContentsMargins(8, 2, 8, 2)
            checkbox_wrapper_layout.addWidget(checkbox)
            layout.addWidget(checkbox_wrapper)

            table = self._new_table(['路径'], [QHeaderView.ResizeMode.Stretch])
            layout.addWidget(table)
            for record in sorted(records, key=self._path_of):
                row = table.rowCount()
                table.insertRow(row)
                path_item = QTableWidgetItem(self._path_of(record))
                path_item.setData(Qt.ItemDataRole.UserRole, record.file_record_id)
                table.setItem(row, 0, path_item)

            self.size_groups.append((checkbox, records))

        layout.addStretch(1)
        self.size_scroll.setWidget(container)
        self._update_compute_button()

    def _populate_md5_tab(self, size_md5):
        self._records_by_id = {}
        self.md5_tables = []
        container = QWidget()
        layout = QVBoxLayout(container)
        layout.setContentsMargins(0, 0, 0, 0)

        for size in sorted(size_md5, reverse=True):
            md5_groups = size_md5[size]
            count = sum(len(records) for records in md5_groups.values())
            layout.addWidget(self._make_group_header(
                f'大小：{human_readable_size(size)}（{count} 条）'
            ))
            table = self._new_table(
                ['勾选删除', 'MD5', '路径'],
                [
                    QHeaderView.ResizeMode.ResizeToContents,
                    QHeaderView.ResizeMode.ResizeToContents,
                    QHeaderView.ResizeMode.Stretch,
                ],
            )
            self.md5_tables.append(table)
            layout.addWidget(table)
            for md5 in sorted(md5_groups):
                for record in sorted(md5_groups[md5], key=self._path_of):
                    self._records_by_id[record.file_record_id] = record
                    row = table.rowCount()
                    table.insertRow(row)
                    check_item = QTableWidgetItem()
                    check_item.setFlags(
                        Qt.ItemFlag.ItemIsUserCheckable | Qt.ItemFlag.ItemIsEnabled
                    )
                    check_item.setCheckState(Qt.CheckState.Unchecked)
                    table.setItem(row, 0, check_item)
                    table.setItem(row, 1, QTableWidgetItem(md5))
                    path_item = QTableWidgetItem(self._path_of(record))
                    path_item.setData(Qt.ItemDataRole.UserRole, record.file_record_id)
                    table.setItem(row, 2, path_item)
        layout.addStretch(1)
        self.md5_scroll.setWidget(container)
        self.delete_button.setEnabled(bool(self.md5_tables))

    @staticmethod
    def _make_group_header(text):
        label = QLabel(text)
        font = label.font()
        font.setBold(True)
        label.setFont(font)
        return label

    @staticmethod
    def _new_table(columns, resize_modes):
        table = QTableWidget(0, len(columns))
        table.setHorizontalHeaderLabels(columns)
        table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        header = table.horizontalHeader()
        for index, mode in enumerate(resize_modes):
            header.setSectionResizeMode(index, mode)
        return table

    def _path_of(self, record):
        return self.app.db.query_file_record_path(record)

    def _update_compute_button(self):
        self.compute_md5_button.setEnabled(
            any(checkbox.isChecked() for checkbox, _ in self.size_groups)
        )

    def _compute_md5(self):
        records = []
        for checkbox, group_records in self.size_groups:
            if checkbox.isChecked():
                records.extend(group_records)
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
        for table in self.md5_tables:
            for row in range(table.rowCount()):
                item = table.item(row, 0)
                if item is not None and item.checkState() == Qt.CheckState.Checked:
                    record_id = table.item(row, 2).data(Qt.ItemDataRole.UserRole)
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
