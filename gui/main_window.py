"""Lcollect 主窗口。"""

import os

from PySide6.QtCore import Qt
from PySide6.QtGui import QAction
from PySide6.QtWidgets import (
    QAbstractItemView,
    QComboBox,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QFormLayout,
    QHeaderView,
    QHBoxLayout,
    QInputDialog,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMenu,
    QMessageBox,
    QProgressDialog,
    QPushButton,
    QSplitter,
    QTableView,
    QToolBar,
    QToolButton,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
    QWidget,
)

from backend import load_database_config, open_database, resolve_database_config
from backend.application import FileManagerApp, human_readable_size
from error import ArgumentError, OperationError

from .file_table_model import FileRecordTableModel
from .qde_confirm_dialog import QdeConfirmDialog
from .qde_result_dialog import QdeResultDialog
from .qt_callbacks import GuiCallbacks
from .redundant_dialog import RedundantDialog
from .sync_dialog import SyncDialog
from .workers import Worker


class MainWindow(QMainWindow):
    """单窗口 + 左右分栏的主界面。"""

    def __init__(self):
        super().__init__()
        self.setWindowTitle('Lcollect')
        self.resize(1000, 620)

        config = load_database_config(resolve_database_config(None))
        self.db = open_database(config)
        self.callbacks = GuiCallbacks(self)
        self.app = FileManagerApp(self.db, self.callbacks)
        self.callbacks.progress_changed.connect(self._on_progress)
        self.callbacks.notify_requested.connect(self._on_notify)

        self._progress_dialog = None
        self._worker = None
        self._worker_on_done = None
        self._build_ui()
        self.refresh_tree()
        self._update_status()

    # ------------------------------------------------------------------
    # UI 构建
    # ------------------------------------------------------------------
    def _build_ui(self):
        splitter = QSplitter(Qt.Orientation.Horizontal)

        self.tree = QTreeWidget()
        self.tree.setHeaderHidden(True)
        self.tree.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.tree.customContextMenuRequested.connect(self._show_tree_menu)
        self.tree.currentItemChanged.connect(self._on_tree_selection)

        left = QWidget()
        left_layout = QVBoxLayout(left)
        left_layout.setContentsMargins(0, 0, 0, 0)

        tree_header = QWidget()
        tree_header_layout = QHBoxLayout(tree_header)
        tree_header_layout.setContentsMargins(0, 0, 0, 0)
        tree_header_layout.addWidget(QLabel('仓库 / 实例'))
        tree_header_layout.addStretch(1)
        new_repo_button = QPushButton('新建仓库')
        new_repo_button.clicked.connect(self._action_mkrepo)
        new_instance_button = QPushButton('登记实例')
        new_instance_button.clicked.connect(self._action_mkins)
        tree_header_layout.addWidget(new_repo_button)
        tree_header_layout.addWidget(new_instance_button)

        left_layout.addWidget(tree_header)
        left_layout.addWidget(self.tree)

        right = QWidget()
        right_layout = QVBoxLayout(right)
        self.search_input = QLineEdit()
        self.search_input.setPlaceholderText('搜索文件名 / 后缀')
        self.search_kind = QComboBox()
        self.search_kind.addItems(['文件名 (fin)', '后缀 (fis)'])
        self.search_button = QPushButton('搜索')
        self.search_button.clicked.connect(self._on_search)
        self.search_reset_button = QPushButton('重置')
        self.search_reset_button.clicked.connect(self._on_search_reset)
        search_bar = QWidget()
        search_layout_row = QHBoxLayout(search_bar)
        search_layout_row.addWidget(self.search_input)
        search_layout_row.addWidget(self.search_kind)
        search_layout_row.addWidget(self.search_button)
        search_layout_row.addWidget(self.search_reset_button)

        self.table_model = FileRecordTableModel(self.db, self)
        self.table = QTableView()
        self.table.setModel(self.table_model)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        header.setSectionResizeMode(1, QHeaderView.ResizeMode.ResizeToContents)
        header.setSectionResizeMode(2, QHeaderView.ResizeMode.ResizeToContents)
        header.setSectionResizeMode(3, QHeaderView.ResizeMode.ResizeToContents)

        self.repo_info_label = QLabel('未选择仓库')
        right_layout.addWidget(self.repo_info_label)
        right_layout.addWidget(search_bar)
        right_layout.addWidget(self.table)

        splitter.addWidget(left)
        splitter.addWidget(right)
        splitter.setStretchFactor(0, 1)
        splitter.setStretchFactor(1, 3)
        self.setCentralWidget(splitter)

        self._build_toolbar()
        self.statusBar().showMessage('就绪')

    def _build_toolbar(self):
        toolbar = QToolBar('工具栏')
        toolbar.setMovable(False)
        self.addToolBar(toolbar)

        def add_action(text, slot):
            action = QAction(text, self)
            action.triggered.connect(slot)
            toolbar.addAction(action)
            return action

        add_action('刷新', self.refresh_tree)
        add_action('查重 (qrf)', self._action_qrf)
        add_action('检查目录 (qde)', self._action_qde)

        database_menu = QMenu('数据库', self)
        for text, slot in [
            ('导出 (dump_db)', self._action_dump_db),
            ('恢复备份 (restore)', self._action_restore),
            ('清空 (clear_db)', self._action_clear_db),
        ]:
            action = database_menu.addAction(text)
            action.triggered.connect(slot)

        database_button = QToolButton()
        database_button.setText('数据库')
        database_button.setPopupMode(QToolButton.ToolButtonPopupMode.InstantPopup)
        database_button.setMenu(database_menu)
        toolbar.addWidget(database_button)

    # ------------------------------------------------------------------
    # 仓库树
    # ------------------------------------------------------------------
    def refresh_tree(self):
        selected_repo, selected_instance = self._current_selection()
        self.tree.clear()
        try:
            repositories = self.app.list_repositories()
            for repository in repositories:
                repo_item = QTreeWidgetItem([repository.name])
                repo_item.setToolTip(0, repository.desc)
                repo_item.setData(0, Qt.ItemDataRole.UserRole, repository.name)
                self.tree.addTopLevelItem(repo_item)
                instances = self.app.list_repository_instances(repository.name)
                for instance_name, instance in instances.items():
                    instance_item = QTreeWidgetItem([instance_name])
                    instance_item.setToolTip(0, instance.path or '无路径')
                    instance_item.setData(0, Qt.ItemDataRole.UserRole, instance_name)
                    repo_item.addChild(instance_item)
                repo_item.setExpanded(True)
        except Exception as e:
            self._show_error(e)

        if selected_repo or selected_instance:
            self._reselect(selected_repo, selected_instance)
        if self.tree.currentItem() is None:
            self.table_model.set_records([])
        self._update_repo_info(self._current_selection()[0])
        self._update_status()

    def _current_selection(self):
        item = self.tree.currentItem()
        if item is None:
            return None, None
        if item.parent() is None:
            return item.text(0), None
        return item.parent().text(0), item.text(0)

    def _reselect(self, repository_name, instance_name):
        for i in range(self.tree.topLevelItemCount()):
            repo_item = self.tree.topLevelItem(i)
            if repo_item.text(0) != repository_name:
                continue
            if instance_name is None:
                self.tree.setCurrentItem(repo_item)
                return
            for j in range(repo_item.childCount()):
                child = repo_item.child(j)
                if child.text(0) == instance_name:
                    self.tree.setCurrentItem(child)
                    return

    def _on_tree_selection(self, current, previous):
        if current is None:
            self.table_model.set_records([])
            self._update_repo_info()
            return
        repository_name = current.text(0) if current.parent() is None else current.parent().text(0)
        records = self.app.repository_file_records(repository_name)
        self._load_records(records)
        self._update_repo_info(repository_name, records)

    def _load_records(self, records):
        self.table_model.set_records(records)

    def _update_repo_info(self, repository_name=None, records=None):
        if not repository_name:
            self.repo_info_label.setText('未选择仓库')
            return
        try:
            repository = self.app.db.find_repository(repository_name)
            if records is None:
                records = self.app.repository_file_records(repository_name)
            size = human_readable_size(sum(record.size for record in records))
            self.repo_info_label.setText(
                f'仓库：{repository.name}　描述：{repository.desc}　总大小：{size}'
            )
        except Exception:
            self.repo_info_label.setText(f'仓库：{repository_name}')

    # ------------------------------------------------------------------
    # 工具栏动作
    # ------------------------------------------------------------------
    def _action_qrf(self):
        dialog = RedundantDialog(self.app, self)
        dialog.exec()
        self.refresh_tree()

    def _action_qde(self):
        path = QFileDialog.getExistingDirectory(self, '选择要检查的目录')
        if not path:
            return
        base = os.path.join(path, '.lyl232fm')
        md5cache = os.path.join(base, 'md5cache.log')
        in_db = os.path.join(base, 'fr_in_db.log')
        not_in_db = os.path.join(base, 'fr_not_in_db.log')

        def plan_task():
            return self.app.plan_directory_existence(path)

        def on_plan(plan):
            compute_md5 = False
            if plan.collision_pairs:
                dialog = QdeConfirmDialog(plan.collision_pairs, self)
                compute_md5 = dialog.exec() == QDialog.DialogCode.Accepted

            def apply_task():
                self.app.apply_directory_existence(
                    plan, compute_md5, md5cache, in_db, not_in_db, path
                )

            def on_applied(_result):
                QdeResultDialog(in_db, not_in_db, self).exec()

            self._run_worker(apply_task, on_applied, '检查目录中')

        self._run_worker(plan_task, on_plan, '扫描目录中')

    def _action_dump_db(self):
        out_dir = self._ask_dump_dir()
        if not out_dir:
            return
        if os.path.exists(out_dir) and os.listdir(out_dir):
            QMessageBox.warning(self, '提示', '导出目录必须为空或不存在')
            return
        try:
            self.app.dump_database(out_dir)
            QMessageBox.information(self, '完成', f'数据已写入 {out_dir}')
        except Exception as e:
            self._show_error(e)

    def _ask_dump_dir(self):
        dialog = QDialog(self)
        dialog.setWindowTitle('导出数据')
        layout = QVBoxLayout(dialog)
        layout.addWidget(QLabel('导出目录：输入一个尚不存在的路径，或选择一个空目录。'))

        path_edit = QLineEdit()
        layout.addWidget(path_edit)

        browse_button = QPushButton('浏览...')

        def browse():
            selected = QFileDialog.getExistingDirectory(dialog, '选择导出目录（必须是空目录）')
            if selected:
                path_edit.setText(selected)

        browse_button.clicked.connect(browse)
        layout.addWidget(browse_button)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel
        )
        buttons.accepted.connect(dialog.accept)
        buttons.rejected.connect(dialog.reject)
        layout.addWidget(buttons)

        if dialog.exec() != QDialog.DialogCode.Accepted:
            return None
        return path_edit.text().strip()

    def _action_restore(self):
        dump_dir = QFileDialog.getExistingDirectory(self, '选择备份目录')
        if not dump_dir:
            return
        if QMessageBox.question(
                self, '恢复备份', f'将从 {dump_dir} 恢复数据库，当前数据将被覆盖，是否继续？'
        ) != QMessageBox.StandardButton.Yes:
            return
        try:
            self.app.initialize_database(dump_dir)
            QMessageBox.information(self, '完成', '恢复完成')
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

    def _action_clear_db(self):
        if QMessageBox.question(
                self, '清空数据库', '您将删除本程序需要的所有数据表，是否继续？'
        ) != QMessageBox.StandardButton.Yes:
            return
        out_dir, ok = QInputDialog.getText(
            self, '清空数据库', '删除前会先导出到一个目录，请输入目录（留空使用默认）：'
        )
        if not ok:
            return
        out_dir = out_dir.strip()
        if out_dir == '':
            base = os.path.join(os.path.abspath('.'), '.lyl232fm')
            os.makedirs(base, exist_ok=True)
            out_dir = os.path.join(base, 'dumped_data')
        if os.path.exists(out_dir):
            QMessageBox.warning(self, '提示', f'路径 {out_dir} 已经存在')
            return
        try:
            self.app.dump_database(out_dir)
            self.app.delete_database()
            QMessageBox.information(self, '完成', '数据库已清空，数据已导出')
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

    # ------------------------------------------------------------------
    # 搜索
    # ------------------------------------------------------------------
    def _on_search(self):
        keyword = self.search_input.text().strip()
        if not keyword:
            return
        try:
            if self.search_kind.currentIndex() == 0:
                records = self.app.find_in_name(keyword)
            else:
                records = self.app.find_in_suffix(keyword)
            self._load_records(records)
        except Exception as e:
            self._show_error(e)

    def _on_search_reset(self):
        self.search_input.clear()
        self.search_kind.setCurrentIndex(0)
        repository_name, _ = self._current_selection()
        if repository_name is None:
            self.table_model.set_records([])
            return
        try:
            self._load_records(self.app.repository_file_records(repository_name))
        except Exception as e:
            self._show_error(e)

    # ------------------------------------------------------------------
    # 右键菜单
    # ------------------------------------------------------------------
    def _show_tree_menu(self, position):
        item = self.tree.itemAt(position)
        menu = QMenu(self)
        actions = [
            ('新建仓库 (mkrepo)', self._action_mkrepo),
            ('登记实例 (mkins)', self._action_mkins),
            ('同步 (sync)', self._action_sync),
            ('取消管理 (cm)', self._action_cm),
            ('删除仓库 (rm)', self._action_rm),
        ]
        for text, slot in actions:
            action = menu.addAction(text)
            action.triggered.connect(slot)
        menu.exec(self.tree.viewport().mapToGlobal(position))

    def _action_mkrepo(self):
        info = self._ask_repository_info()
        if info is None:
            return
        name, desc = info
        if not name:
            return
        try:
            self.app.create_repository(name, desc)
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

    def _ask_repository_info(self):
        dialog = QDialog(self)
        dialog.setWindowTitle('新建仓库')
        layout = QVBoxLayout(dialog)

        form = QFormLayout()
        name_edit = QLineEdit()
        desc_edit = QLineEdit()
        form.addRow('仓库名：', name_edit)
        form.addRow('仓库描述：', desc_edit)
        layout.addLayout(form)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel
        )
        buttons.accepted.connect(dialog.accept)
        buttons.rejected.connect(dialog.reject)
        layout.addWidget(buttons)

        if dialog.exec() != QDialog.DialogCode.Accepted:
            return None
        return name_edit.text().strip(), desc_edit.text().strip()

    def _action_mkins(self):
        path = QFileDialog.getExistingDirectory(self, '选择要登记的目录')
        if not path:
            return
        repository_names = [repo.name for repo in self.app.list_repositories()]
        if not repository_names:
            QMessageBox.information(self, '提示', '请先创建一个仓库')
            return
        info = self._ask_instance_info(repository_names, path)
        if info is None:
            return
        repository_name, instance_name = info
        if not instance_name:
            return
        try:
            self.app.create_repository_instance(path, repository_name, instance_name)
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

    def _ask_instance_info(self, repository_names, path):
        dialog = QDialog(self)
        dialog.setWindowTitle('登记实例')
        layout = QVBoxLayout(dialog)

        layout.addWidget(QLabel(f'目录：{os.path.abspath(path)}'))

        form = QFormLayout()
        repo_combo = QComboBox()
        repo_combo.addItems(repository_names)
        instance_edit = QLineEdit()
        form.addRow('仓库：', repo_combo)
        form.addRow('实例名：', instance_edit)
        layout.addLayout(form)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel
        )
        buttons.accepted.connect(dialog.accept)
        buttons.rejected.connect(dialog.reject)
        layout.addWidget(buttons)

        if dialog.exec() != QDialog.DialogCode.Accepted:
            return None
        return repo_combo.currentText(), instance_edit.text().strip()

    def _action_sync(self):
        repository_name, instance_name = self._current_selection()
        if instance_name is None:
            QMessageBox.information(self, '提示', '请先在左侧选择一个实例')
            return
        try:
            instance = self.app.db.find_repository_instance(repository_name, instance_name)
            if instance.path is None:
                raise OperationError(f'实例 {instance_name} 没有注册路径')
            dialog = SyncDialog(self.app, repository_name, instance_name, instance.path, self)
            dialog.exec()
            self.refresh_tree()
            self._on_tree_selection(self.tree.currentItem(), None)
        except Exception as e:
            self._show_error(e)

    def _action_cm(self):
        repository_name, instance_name = self._current_selection()
        if instance_name is None:
            QMessageBox.information(self, '提示', '请先在左侧选择一个实例')
            return
        if QMessageBox.question(
                self, '取消管理', f'将取消管理实例：{instance_name}，是否继续？'
        ) != QMessageBox.StandardButton.Yes:
            return
        try:
            self.app.cancel_management(instance_name)
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

    def _action_rm(self):
        repository_name, instance_name = self._current_selection()
        if repository_name is None:
            QMessageBox.information(self, '提示', '请先在左侧选择一个仓库')
            return
        if instance_name is not None:
            QMessageBox.information(self, '提示', '删除仓库请选择仓库节点本身')
            return
        if QMessageBox.question(
                self, '删除仓库', f'将删除仓库：{repository_name}，是否继续？'
        ) != QMessageBox.StandardButton.Yes:
            return
        try:
            self.app.remove_repository(repository_name)
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

    # ------------------------------------------------------------------
    # 后台任务与错误处理
    # ------------------------------------------------------------------
    def _run_worker(self, fn, on_done=None, title='处理中'):
        self.callbacks.cancelled = False
        self._progress_dialog = QProgressDialog(title, '取消', 0, 100, self)
        self._progress_dialog.setWindowModality(Qt.WindowModality.WindowModal)
        self._progress_dialog.setAutoClose(False)
        self._progress_dialog.setAutoReset(False)
        self._progress_dialog.canceled.connect(lambda: setattr(self.callbacks, 'cancelled', True))

        self._worker_on_done = on_done
        worker = Worker(fn)
        worker.finished.connect(self._on_worker_finished)
        worker.failed.connect(self._on_worker_failed)
        self._worker = worker
        self._progress_dialog.setValue(0)
        self._progress_dialog.show()
        worker.start()

    def _on_worker_finished(self, result):
        self._progress_dialog.close()
        self._progress_dialog = None
        on_done = self._worker_on_done
        self._worker_on_done = None
        if on_done is not None:
            on_done(result)

    def _on_worker_failed(self, message):
        self._progress_dialog.close()
        self._progress_dialog = None
        self._worker_on_done = None
        self._show_error_message(message)

    def _on_progress(self, done, total):
        if self._progress_dialog is None:
            return
        if total > 0:
            self._progress_dialog.setMaximum(total)
            self._progress_dialog.setValue(done)
        self._progress_dialog.setLabelText(f'{done}/{total}')

    def _on_notify(self, message):
        self.statusBar().showMessage(message, 5000)

    def _show_error(self, error):
        if isinstance(error, OperationError):
            QMessageBox.warning(self, '操作错误', str(error))
        elif isinstance(error, ArgumentError):
            QMessageBox.information(self, '输入校验', str(error))
        else:
            self._show_error_message(str(error))

    def _show_error_message(self, message):
        QMessageBox.critical(self, '错误', message)

    def _update_status(self):
        root = getattr(self.db, 'data_base_root_path', '未知')
        self.statusBar().showMessage(f'数据库位置：{root}')
