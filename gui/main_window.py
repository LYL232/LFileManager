"""Lcollect 主窗口。"""

import os

from PySide6.QtCore import Qt
from PySide6.QtGui import QAction
from PySide6.QtWidgets import (
    QComboBox,
    QFileDialog,
    QHBoxLayout,
    QInputDialog,
    QLineEdit,
    QMainWindow,
    QMenu,
    QMessageBox,
    QProgressDialog,
    QPushButton,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QToolBar,
    QTreeWidget,
    QTreeWidgetItem,
    QVBoxLayout,
    QWidget,
)

from backend import load_database_config, open_database, resolve_database_config
from backend.application import FileManagerApp, human_readable_size
from error import ArgumentError, OperationError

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
        self._build_ui()
        self.refresh_tree()
        self._update_status()

    # ------------------------------------------------------------------
    # UI 构建
    # ------------------------------------------------------------------
    def _build_ui(self):
        splitter = QSplitter(Qt.Orientation.Horizontal)

        self.tree = QTreeWidget()
        self.tree.setHeaderLabel('仓库 / 实例')
        self.tree.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.tree.customContextMenuRequested.connect(self._show_tree_menu)
        self.tree.currentItemChanged.connect(self._on_tree_selection)

        right = QWidget()
        right_layout = QVBoxLayout(right)
        self.search_input = QLineEdit()
        self.search_input.setPlaceholderText('搜索文件名 / 后缀')
        self.search_kind = QComboBox()
        self.search_kind.addItems(['文件名 (fin)', '后缀 (fis)'])
        self.search_button = QPushButton('搜索')
        self.search_button.clicked.connect(self._on_search)
        search_bar = QWidget()
        search_layout_row = QHBoxLayout(search_bar)
        search_layout_row.addWidget(self.search_input)
        search_layout_row.addWidget(self.search_kind)
        search_layout_row.addWidget(self.search_button)

        self.table = QTableWidget(0, 4)
        self.table.setHorizontalHeaderLabels(['相对路径', '大小', '修改时间', 'MD5 已计算'])
        self.table.horizontalHeader().setStretchLastSection(False)
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)

        right_layout.addWidget(search_bar)
        right_layout.addWidget(self.table)

        splitter.addWidget(self.tree)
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
        add_action('文件记录 (fr)', self._action_fr)
        add_action('总大小 (size)', self._action_size)
        add_action('查重 (qrf)', self._action_qrf)
        add_action('检查目录 (qde)', self._action_qde)
        add_action('导出 (dump_db)', self._action_dump_db)
        add_action('清空 (clear_db)', self._action_clear_db)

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
            self.table.setRowCount(0)
            return
        repository_name = current.text(0) if current.parent() is None else current.parent().text(0)
        self._load_records(self.app.repository_file_records(repository_name))

    def _load_records(self, records):
        self.table.setRowCount(0)
        for record in records:
            row = self.table.rowCount()
            self.table.insertRow(row)
            path = self.db.query_file_record_path(record)[1:]
            md5_text = '是' if record.md5 != record.EMPTY_MD5 else '否'
            values = [
                path,
                human_readable_size(record.size),
                record.modified_date,
                md5_text,
            ]
            for column, value in enumerate(values):
                item = QTableWidgetItem(str(value))
                item.setData(Qt.ItemDataRole.UserRole, path)
                self.table.setItem(row, column, item)

    # ------------------------------------------------------------------
    # 工具栏动作
    # ------------------------------------------------------------------
    def _action_fr(self):
        repository_name, _ = self._current_selection()
        if repository_name is None:
            QMessageBox.information(self, '提示', '请先在左侧选择一个仓库或实例')
            return
        try:
            self._load_records(self.app.repository_file_records(repository_name))
        except Exception as e:
            self._show_error(e)

    def _action_size(self):
        repository_name, _ = self._current_selection()
        if repository_name is None:
            QMessageBox.information(self, '提示', '请先在左侧选择一个仓库或实例')
            return
        try:
            size = self.app.query_size(repository_name)
            self.statusBar().showMessage(f'{repository_name} 总大小：{size}')
            QMessageBox.information(self, '总大小', f'{repository_name}：{size}')
        except Exception as e:
            self._show_error(e)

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

        def task():
            self.app.query_directory_file_records_existence(path, md5cache, in_db, not_in_db)
            return in_db, not_in_db, md5cache

        def done(result):
            in_db, not_in_db, md5cache = result
            QMessageBox.information(
                self, '检查完成',
                f'在数据库中的记录：{in_db}\n不在数据库中的记录：{not_in_db}\nMD5 缓存：{md5cache}'
            )

        self._run_worker(task, done, '检查目录中')

    def _action_dump_db(self):
        out_dir = QFileDialog.getExistingDirectory(self, '选择导出目录（必须为空目录）')
        if not out_dir:
            return
        if os.path.exists(out_dir) and os.listdir(out_dir):
            QMessageBox.warning(self, '提示', '导出目录必须为空')
            return
        try:
            self.app.dump_database(out_dir)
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
        name, ok = QInputDialog.getText(self, '新建仓库', '仓库名：')
        if not ok or not name.strip():
            return
        desc, ok = QInputDialog.getText(self, '新建仓库', '仓库描述：')
        if not ok:
            return
        try:
            self.app.create_repository(name.strip(), desc)
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

    def _action_mkins(self):
        path = QFileDialog.getExistingDirectory(self, '选择要登记的目录')
        if not path:
            return
        repository_names = [repo.name for repo in self.app.list_repositories()]
        if not repository_names:
            QMessageBox.information(self, '提示', '请先创建一个仓库')
            return
        repository_name, ok = QInputDialog.getItem(
            self, '登记实例', '选择仓库：', repository_names, 0, False
        )
        if not ok:
            return
        instance_name, ok = QInputDialog.getText(self, '登记实例', '实例名：')
        if not ok or not instance_name.strip():
            return
        try:
            self.app.create_repository_instance(path, repository_name, instance_name.strip())
            self.refresh_tree()
        except Exception as e:
            self._show_error(e)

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

        worker = Worker(fn)

        def done(result):
            self._progress_dialog.close()
            self._progress_dialog = None
            if on_done is not None:
                on_done(result)

        def failed(message):
            self._progress_dialog.close()
            self._progress_dialog = None
            self._show_error_message(message)

        worker.finished.connect(done)
        worker.failed.connect(failed)
        self._worker = worker
        self._progress_dialog.setValue(0)
        self._progress_dialog.show()
        worker.start()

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
