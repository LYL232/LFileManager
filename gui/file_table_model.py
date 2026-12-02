"""文件记录表的 Qt 模型，按需渲染，支持大量记录。"""

from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt

from backend.application import human_readable_size


class FileRecordTableModel(QAbstractTableModel):
    HEADERS = ['相对路径', '大小', '修改时间', 'MD5']

    def __init__(self, db, parent=None):
        super().__init__(parent)
        self._db = db
        self._records = []

    def set_records(self, records):
        self.beginResetModel()
        self._records = list(records)
        self.endResetModel()

    def rowCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self._records)

    def columnCount(self, parent=QModelIndex()):
        return len(self.HEADERS)

    def headerData(self, section, orientation, role=Qt.ItemDataRole.DisplayRole):
        if orientation == Qt.Orientation.Horizontal and role == Qt.ItemDataRole.DisplayRole:
            return self.HEADERS[section]
        return None

    def data(self, index, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid():
            return None
        record = self._records[index.row()]
        if role == Qt.ItemDataRole.DisplayRole:
            column = index.column()
            if column == 0:
                return self._db.query_file_record_path(record)[1:]
            if column == 1:
                return human_readable_size(record.size)
            if column == 2:
                return record.modified_date
            if column == 3:
                return record.md5
        return None
