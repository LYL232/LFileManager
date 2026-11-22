from .base import BaseScript, DataBaseScript, SingleTransactionScript, FileMD5ComputingScript
from .database import InitializeDataBaseScript, ClearDataBaseScript, DumpDatabaseScript
from .common import (
    MakeRepositoryInstanceScript,
    SyncRepositoryInstanceScript,
    CancelManagementScript,
    MakeDirectoryScript,
    RemoveRepositoryScript,
    QueryRepositoryScript,
    QueryFileRecordScript,
    QueryRedundantFileScript,
    QuerySizeScript,
    FindInNameScript, FindInSuffixScript,
    QueryDirectoryFileRecordsExistenceScript
)

SCRIPTS = {
    'init_db': InitializeDataBaseScript,
    'clear_db': ClearDataBaseScript,
    'mkins': MakeRepositoryInstanceScript,
    'sync': SyncRepositoryInstanceScript,
    'manage': SyncRepositoryInstanceScript,
    'cm': CancelManagementScript,
    'mkrepo': MakeDirectoryScript,
    'rm': RemoveRepositoryScript,
    'ls': QueryRepositoryScript,
    'fr': QueryFileRecordScript,
    'size': QuerySizeScript,
    'dump_db': DumpDatabaseScript,
    'qrf': QueryRedundantFileScript,
    'fin': FindInNameScript,
    'fis': FindInSuffixScript,
    'qde': QueryDirectoryFileRecordsExistenceScript,
}
