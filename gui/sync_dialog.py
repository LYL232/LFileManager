"""同步向导对话框。"""

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QComboBox,
    QDialog,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QMessageBox,
    QProgressDialog,
    QPushButton,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)

from .workers import Worker


class NoWheelComboBox(QComboBox):
    """忽略滚轮事件的下拉框，避免浏览表格时误改动作选择。"""

    def wheelEvent(self, event):
        event.ignore()


class SyncDialog(QDialog):
    """把同步计划列成可勾选表，逐项选择动作后执行。"""

    ACTION_INSERT_MD5 = '写入数据库(计算MD5)'
    ACTION_INSERT_PLAIN = '写入数据库(不计算MD5)'
    ACTION_DELETE_LOCAL = '删除本地文件'
    ACTION_DELETE_DB = '删除数据库记录'
    ACTION_COPY_FROM_OTHER = '从其他实例复制'
    ACTION_UPDATE_MD5 = '以本地覆盖数据库(计算MD5)'
    ACTION_UPDATE_PLAIN = '以本地覆盖数据库(不计算MD5)'
    ACTION_MOVE_LOCAL = '移动本地文件到新路径'
    ACTION_RECORD_MOVE_CONFIRMED = '记录为移动(确定)'
    ACTION_RECORD_MOVE_UNCERTAIN = '记录为移动(不确定)'
    ACTION_CONFIRM_BY_MD5 = '计算MD5确认'

    def __init__(self, app, repository_name, instance_name, instance_path, parent=None):
        super().__init__(parent)
        self.app = app
        self.repository_name = repository_name
        self.instance_name = instance_name
        self.instance_path = instance_path
        self.plan = None
        self._worker = None
        self._progress_dialog = None
        self._moves_by_source = {}
        self._candidates_by_local_path = {}
        self.setWindowTitle(f'同步 - {repository_name}/{instance_name}')
        self.resize(860, 520)

        layout = QVBoxLayout(self)
        self.status_label = QLabel('正在计算同步计划...')
        layout.addWidget(self.status_label)

        self.table = QTableWidget(0, 4)
        self.table.setHorizontalHeaderLabels(['勾选', '类型', '路径', '动作'])
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.ResizeToContents)
        header.setSectionResizeMode(1, QHeaderView.ResizeMode.ResizeToContents)
        header.setSectionResizeMode(2, QHeaderView.ResizeMode.Stretch)
        header.setSectionResizeMode(3, QHeaderView.ResizeMode.Fixed)
        longest_action = max([
            self.ACTION_INSERT_MD5,
            self.ACTION_INSERT_PLAIN,
            self.ACTION_DELETE_LOCAL,
            self.ACTION_DELETE_DB,
            self.ACTION_COPY_FROM_OTHER,
            self.ACTION_UPDATE_MD5,
            self.ACTION_UPDATE_PLAIN,
            self.ACTION_MOVE_LOCAL,
            self.ACTION_RECORD_MOVE_CONFIRMED,
            self.ACTION_RECORD_MOVE_UNCERTAIN,
            self.ACTION_CONFIRM_BY_MD5,
        ], key=len)
        self.table.setColumnWidth(
            3, self.table.fontMetrics().horizontalAdvance(longest_action) + 48
        )
        layout.addWidget(self.table)

        buttons = QWidget()
        buttons_layout = QHBoxLayout(buttons)
        self.select_all_button = QPushButton('全选变更项')
        self.select_all_button.clicked.connect(self._select_all)
        self.execute_button = QPushButton('执行')
        self.execute_button.setEnabled(False)
        self.execute_button.clicked.connect(self._execute)
        close_button = QPushButton('关闭')
        close_button.clicked.connect(self.reject)
        buttons_layout.addWidget(self.select_all_button)
        buttons_layout.addWidget(self.execute_button)
        buttons_layout.addStretch(1)
        buttons_layout.addWidget(close_button)
        layout.addWidget(buttons)

        self._start_compute()

    def _start_compute(self):
        worker = Worker(lambda: self.app.compute_sync_plan(
            self.instance_path, self.repository_name, self.instance_name
        ))
        worker.finished.connect(self._on_plan_ready)
        worker.failed.connect(self._on_compute_failed)
        self._worker = worker
        worker.start()

    def _on_plan_ready(self, plan):
        self.plan = plan
        self._populate(plan)
        self.status_label.setText(
            f'新增 {len(plan.local_only)}，删除 {len(plan.db_only)}，'
            f'修改 {len(plan.conflict)}，移动 {len(plan.moves_to_apply)}，'
            f'疑似移动 {len(plan.move_candidates)}，匹配 {plan.matched_count}'
        )
        self.execute_button.setEnabled(True)

    def _on_compute_failed(self, message):
        self.status_label.setText(f'计算同步计划失败：{message}')
        QMessageBox.critical(self, '错误', message)

    def _populate(self, plan):
        self.table.setRowCount(0)
        self._add_rows('新增', sorted(plan.local_only), [
            self.ACTION_INSERT_PLAIN, self.ACTION_INSERT_MD5, self.ACTION_DELETE_LOCAL,
        ], default=self.ACTION_INSERT_PLAIN)
        self._add_rows('删除', sorted(plan.db_only), [
            self.ACTION_DELETE_DB, self.ACTION_COPY_FROM_OTHER,
        ], default=self.ACTION_DELETE_DB)
        self._add_rows('修改', sorted(plan.conflict), [
            self.ACTION_UPDATE_PLAIN, self.ACTION_UPDATE_MD5, self.ACTION_DELETE_LOCAL,
        ], default=self.ACTION_UPDATE_PLAIN)
        self._add_move_rows(plan)

    def _add_move_rows(self, plan):
        self._moves_by_source = {}
        self._candidates_by_local_path = {}
        for move in plan.moves_to_apply:
            self._moves_by_source[move.source_path] = move
            row = self.table.rowCount()
            self.table.insertRow(row)
            check_item = QTableWidgetItem()
            check_item.setFlags(Qt.ItemFlag.ItemIsUserCheckable | Qt.ItemFlag.ItemIsEnabled)
            check_item.setCheckState(Qt.CheckState.Checked)
            self.table.setItem(row, 0, check_item)
            self.table.setItem(row, 1, QTableWidgetItem('移动'))
            path_item = QTableWidgetItem(f'{move.source_path} -> {move.target_path}')
            path_item.setData(Qt.ItemDataRole.UserRole, move.source_path)
            self.table.setItem(row, 2, path_item)
            combo = NoWheelComboBox()
            combo.addItems([self.ACTION_MOVE_LOCAL])
            self.table.setCellWidget(row, 3, combo)

        for candidate in plan.move_candidates:
            self._candidates_by_local_path[candidate.local_path] = candidate
            actions = [self.ACTION_RECORD_MOVE_CONFIRMED, self.ACTION_RECORD_MOVE_UNCERTAIN]
            if candidate.db_record.md5 != candidate.db_record.EMPTY_MD5:
                actions.append(self.ACTION_CONFIRM_BY_MD5)
            row = self.table.rowCount()
            self.table.insertRow(row)
            check_item = QTableWidgetItem()
            check_item.setFlags(Qt.ItemFlag.ItemIsUserCheckable | Qt.ItemFlag.ItemIsEnabled)
            check_item.setCheckState(Qt.CheckState.Unchecked)
            self.table.setItem(row, 0, check_item)
            self.table.setItem(row, 1, QTableWidgetItem('疑似移动'))
            path_item = QTableWidgetItem(
                f'{self.app.db.query_file_record_path(candidate.db_record)} -> {candidate.local_path}'
            )
            path_item.setData(Qt.ItemDataRole.UserRole, candidate.local_path)
            self.table.setItem(row, 2, path_item)
            combo = NoWheelComboBox()
            combo.addItems(actions)
            self.table.setCellWidget(row, 3, combo)

    def _add_rows(self, kind, paths, actions, default):
        for path in paths:
            row = self.table.rowCount()
            self.table.insertRow(row)
            check_item = QTableWidgetItem()
            check_item.setFlags(Qt.ItemFlag.ItemIsUserCheckable | Qt.ItemFlag.ItemIsEnabled)
            check_item.setCheckState(Qt.CheckState.Checked)
            self.table.setItem(row, 0, check_item)
            self.table.setItem(row, 1, QTableWidgetItem(kind))
            path_item = QTableWidgetItem(path)
            path_item.setData(Qt.ItemDataRole.UserRole, path)
            self.table.setItem(row, 2, path_item)
            combo = NoWheelComboBox()
            combo.addItems(actions)
            combo.setCurrentText(default)
            self.table.setCellWidget(row, 3, combo)

    def _select_all(self):
        for row in range(self.table.rowCount()):
            item = self.table.item(row, 0)
            if item is not None and item.flags() & Qt.ItemFlag.ItemIsUserCheckable:
                item.setCheckState(Qt.CheckState.Checked)

    def _collect_selected(self):
        result = {
            'insert_md5': [],
            'insert_plain': [],
            'delete_local': [],
            'delete_db': [],
            'copy': [],
            'update_md5': [],
            'update_plain': [],
            'move': [],
            'record_move_confirmed': [],
            'record_move_uncertain': [],
            'confirm_by_md5': [],
        }
        for row in range(self.table.rowCount()):
            check_item = self.table.item(row, 0)
            if check_item is None or check_item.checkState() != Qt.CheckState.Checked:
                continue
            kind = self.table.item(row, 1).text()
            path = self.table.item(row, 2).data(Qt.ItemDataRole.UserRole)
            action = self.table.cellWidget(row, 3).currentText()
            if kind == '新增':
                if action == self.ACTION_INSERT_MD5:
                    result['insert_md5'].append(path)
                elif action == self.ACTION_INSERT_PLAIN:
                    result['insert_plain'].append(path)
                else:
                    result['delete_local'].append(path)
            elif kind == '删除':
                if action == self.ACTION_DELETE_DB:
                    result['delete_db'].append(path)
                else:
                    result['copy'].append(path)
            elif kind == '移动':
                result['move'].append(path)
            elif kind == '疑似移动':
                if action == self.ACTION_RECORD_MOVE_CONFIRMED:
                    result['record_move_confirmed'].append(path)
                elif action == self.ACTION_RECORD_MOVE_UNCERTAIN:
                    result['record_move_uncertain'].append(path)
                else:
                    result['confirm_by_md5'].append(path)
            else:
                if action == self.ACTION_UPDATE_MD5:
                    result['update_md5'].append(path)
                elif action == self.ACTION_UPDATE_PLAIN:
                    result['update_plain'].append(path)
                else:
                    result['delete_local'].append(path)
        return result

    def _execute(self):
        selected = self._collect_selected()
        total = sum(len(v) for v in selected.values())
        if total == 0:
            QMessageBox.information(self, '提示', '没有勾选任何变更项')
            return
        if QMessageBox.question(
                self, '执行同步', f'将执行 {total} 项变更，是否继续？'
        ) != QMessageBox.StandardButton.Yes:
            return

        self.execute_button.setEnabled(False)
        self.app.callbacks.cancelled = False
        self._progress_dialog = QProgressDialog('正在同步...', '取消', 0, 100, self)
        self._progress_dialog.setWindowModality(Qt.WindowModality.WindowModal)
        self._progress_dialog.setAutoClose(False)
        self._progress_dialog.setAutoReset(False)
        self._progress_dialog.setMinimumDuration(0)

        self.app.callbacks.progress_changed.connect(self._on_sync_progress)
        self._progress_dialog.canceled.connect(
            lambda: setattr(self.app.callbacks, 'cancelled', True)
        )

        worker = Worker(lambda: self._apply(selected))
        worker.finished.connect(self._on_sync_done)
        worker.failed.connect(self._on_sync_failed)
        self._worker = worker
        self._progress_dialog.show()
        worker.start()

    def _on_sync_progress(self, done, total):
        if total > 0:
            self._progress_dialog.setMaximum(total)
            self._progress_dialog.setValue(done)
        self._progress_dialog.setLabelText(f'{done}/{total}')

    def _on_sync_done(self, result):
        self.app.callbacks.progress_changed.disconnect(self._on_sync_progress)
        self._progress_dialog.close()
        self._progress_dialog = None
        summary, empty_dirs = result
        if empty_dirs:
            lines = '\n'.join(empty_dirs)
            if QMessageBox.question(
                    self, '删除空目录', f'检测到以下空目录：\n{lines}\n\n是否删除？'
            ) == QMessageBox.StandardButton.Yes:
                removed = self.app.remove_empty_dirs(empty_dirs)
                summary += f'\n删除空目录 {removed} 个'
        QMessageBox.information(self, '完成', summary)
        self.accept()

    def _on_sync_failed(self, message):
        self.app.callbacks.progress_changed.disconnect(self._on_sync_progress)
        self._progress_dialog.close()
        self._progress_dialog = None
        QMessageBox.critical(self, '错误', message)
        self.execute_button.setEnabled(True)

    def _apply(self, selected):
        plan = self.plan
        instance = plan.repository_instance
        summary = []

        if selected['delete_db']:
            records = [plan.db_records[path] for path in selected['delete_db']]
            deleted = self.app.delete_file_records(records)
            summary.append(f'删除数据库记录 {deleted} 条')

        if selected['copy']:
            records = [plan.db_records[path] for path in selected['copy']]
            copied, missing = self.app.copy_records_from_other_instances(
                instance, plan.instance_path, records
            )
            summary.append(f'从其他实例复制 {copied} 个文件')
            if missing:
                summary.append(f'{len(missing)} 个文件在其他实例中未找到')

        if selected['insert_md5']:
            pairs = [(path, plan.local_records[path]) for path in selected['insert_md5']]
            inserted = self.app.insert_file_records(instance, pairs, compute_md5=True)
            summary.append(f'新增(计算MD5) {inserted} 条')

        if selected['insert_plain']:
            pairs = [(path, plan.local_records[path]) for path in selected['insert_plain']]
            inserted = self.app.insert_file_records(instance, pairs, compute_md5=False)
            summary.append(f'新增(不计算MD5) {inserted} 条')

        if selected['update_md5']:
            records = self._prepare_update_records(selected['update_md5'])
            updated = self.app.update_file_records(instance, records, compute_md5=True)
            summary.append(f'更新(计算MD5) {updated} 条')

        if selected['update_plain']:
            records = self._prepare_update_records(selected['update_plain'])
            updated = self.app.update_file_records(instance, records, compute_md5=False)
            summary.append(f'更新(不计算MD5) {updated} 条')

        if selected['delete_local']:
            deleted = self.app.delete_local_files(plan.instance_path, selected['delete_local'])
            summary.append(f'删除本地文件 {deleted} 个')

        if selected['move']:
            moved = 0
            for source_path in selected['move']:
                move = self._moves_by_source[source_path]
                if self.app.move_local_file(plan.instance_path, move.source_path, move.target_path):
                    moved += 1
            summary.append(f'移动本地文件 {moved} 个')

        if selected['record_move_confirmed']:
            for path in selected['record_move_confirmed']:
                candidate = self._candidates_by_local_path[path]
                self.app.record_file_move(
                    instance, candidate.db_record, candidate.local_path, candidate.local_record, True
                )
            summary.append(f'记录移动(确定) {len(selected["record_move_confirmed"])} 条')

        if selected['record_move_uncertain']:
            for path in selected['record_move_uncertain']:
                candidate = self._candidates_by_local_path[path]
                self.app.record_file_move(
                    instance, candidate.db_record, candidate.local_path, candidate.local_record, False
                )
            summary.append(f'记录移动(不确定) {len(selected["record_move_uncertain"])} 条')

        if selected['confirm_by_md5']:
            confirmed_count = 0
            mismatched = []
            for path in selected['confirm_by_md5']:
                candidate = self._candidates_by_local_path[path]
                if self.app.confirm_move_candidate_by_md5(
                        plan.instance_path, candidate.db_record, candidate.local_path
                ):
                    self.app.record_file_move(
                        instance, candidate.db_record, candidate.local_path, candidate.local_record, True
                    )
                    confirmed_count += 1
                else:
                    mismatched.append(path)
            summary.append(f'MD5确认移动 {confirmed_count} 条')
            if mismatched:
                summary.append(f'{len(mismatched)} 条 MD5 不一致，未记录移动')

        empty_dirs = self.app.find_empty_dirs(plan.instance_path)
        summary_text = '\n'.join(summary) if summary else '没有需要执行的动作'
        return summary_text, empty_dirs

    def _prepare_update_records(self, paths):
        records = []
        for path in paths:
            local_record = self.plan.local_records[path]
            db_record = self.plan.db_records[path]
            local_record.file_record_id = db_record.file_record_id
            local_record.directory_file_record_id = db_record.directory_file_record_id
            records.append(local_record)
        return records
