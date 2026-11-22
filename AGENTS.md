# Lcollect 归档 / 交接文档

> 本文档是后续开发时与 Codex agent 沟通的统一依据。开始任何改动前先读本文档和 `TODO.md`。

## 项目目标

这是一个 Python 文件记录工具：管理多个物理介质上的备份，查询重复文件并用 MD5 确认，重复时可通过命令行删除以尽量保持一致。原来用 MySQL，现改为纯文本存储（当前后端为 `database/brute.py` 的 `BruteDatabase`）。

## 设计约定（必须遵守）

1. 个人使用，规模最多上百万条记录，数据可完全放内存。
2. 磁盘上用树结构存储：目录和文件都记成 `FileRecord`，目录通过 `children_id` 挂子记录；**不存完整路径**，加载后在内存中展开成路径。
3. `FileRecord` 只做纯数据记录：`file_record_id`、`directory_file_record_id`、`children_id`、`name`、`suffix`、`size`、`modified_time`、`md5`。路径信息放在 `BruteDatabaseImage.file_record_path`（id -> 仓库内相对路径），不放在 Record 上。
4. 命令只修改内存镜像，不直接动物理文件；需要改动物理文件时走独立的“同步”命令，执行前先输出完整变更清单（新增/删除/修改/冲突），用户逐行确认后才执行。
5. 保持纯文本存储，不引入服务型数据库；删除操作保守，逐条询问。
6. 改动规范：小步提交，每步代码量尽量 200 行以内；只做必要逻辑修改，不做等价改写；代码格式和风格优化放到后期；改完做最小验证。

## 已完成（截至本归档）

### 步骤 1：修复 `database/brute.py` 的数据往返硬 bug

- 修复 `BruteDatabaseImage.copy` 遍历实例字典时漏用 `.items()`。
- `_load_image_from_file`：从父指针重建 `children_id`，并完整返回 `repository_instance`、`file_record`、`next_file_record_id`。
- 保存实例时字段顺序改为 `仓库名/实例名/路径`，与读取一致；路径为 `None` 时写空字符串。
- `new_repository_instance` 改用 `_find_repository_instances`，修复首个实例报“仓库不存在”。
- `delete_file_records` 真正删除节点并同步父节点的 `children_id`。
- `delete_repository` 检查根节点是否有子记录、是否有实例后再删除。
- `_find_file_in_directory`、`_query_directory_file_record_ids_by_size_and_md5` 遍历 `children_id.values()` 而非 key。
- 修复 `%.lfm_default_database` 路径解析，用 `dirname(__file__)` 相对项目根目录。

### 步骤 2：本地扫描 + 路径放 DatabaseImage

- `base/repository.py`：`instance_file_records()` / `get_directory_file_records()` 返回 `List[Tuple[str, FileRecord]]`，元组第一项是仓库内相对路径（以 `/` 开头），`FileRecord` 保持纯数据。
- `database/brute.py`：
  - `BruteDatabaseImage` 增加 `file_record_path: Dict[int, str]`，加载时用 `_build_file_record_paths` 展开，插入/删除时同步维护，不落盘。
  - `_write_new_file_records(repository_name, file_records)` 接收 `(路径, 记录)`，新增 `_ensure_directory_path` 按路径分量建目录节点。
  - `file_record_path()` 改为直接读镜像缓存。
  - `repository_file_records()` 只返回文件（过滤掉有子记录的目录节点）。
- `database/database.py`：`new_file_records` 接收 `(路径, 记录)`；`query_file_record_path` 改为 `'/' + self.file_record_path(record)`，修复原来 `''.join` 拼串和根目录名混入路径的问题。
- `scripts/base.py`：新增 `insert_file_records_with_md5`；`file_record_output_lines` 不再重复拼文件名。
- `scripts/common.py`：`mkins` 首次导入走 `(路径, 记录)`；`_compare_local_records_to_db_records` 的 `local_records` 参数改为字典；`_create_or_update_repository_instance` 返回实例对象。

当前可跑通：`init_db -> mkrepo -> mkins（首次导入）-> fr`，`fr` 只列文件且路径正确。

## 待办（下一步按此顺序）

1. **步骤 3：对比/同步分支**。`mkins` 在数据库非空时会进入 `_compare_local_records_to_db_records` 及后续 `_common_path_*`、`_unique_*`，这些还是旧逻辑，需按新模型重写；并按设计拆出独立 `sync`/`manage` 命令：先列完整变更清单，逐行确认后执行。
2. **P1 脚本迁移**：`qrf`、`size`、`fid`/`fin`/`fis`、`qde`、`cm` 从旧 MySQL 接口迁到新模型。
3. **P1 备份恢复**：重做 `dump_db` / `init_db <备份路径>`，恢复逻辑还在用已删除的 `DirectoryRecord`、`ManagementRecord`。
4. **P1 存储**：改 JSONL，弃用手写 `,`、`/` 分隔符；修改时间用 `getmtime` float 或 `st_mtime_ns`。
5. **P2 健壮性**：`assert + SelfRaisingError` 改显式 `raise`（`python -O` 会跳过 assert）；落盘改临时文件 + 原子 rename；命令与文档统一（`lfm.bat`/`lfm.ps1`、readme 中 `repoins` 与代码 `mkins`、补充 sync 说明）；清理死代码；修复小 bug。

## 已知遗留问题（迁移未完成点）

- `scripts/common.py`：
  - `_get_repository_instance_from_path` 有调试输出 `print(f'info', info)`，错误信息引用 `info["instance"]`，回退用 `info['name']` / `info['tag']`，与 `_write_repository_instance_info` 写入的 `repository` / `instance_name` 不一致。
  - `_common_path_match_with_db_md5_action` 调用 `local_record.compute_md5()`（已不存在）。
  - `_common_path_conflict_action` 用 `query_file_record_split_path(local_record)` 处理本地记录（本地记录未入库，应直接用元组里的路径）。
  - `_unique_db_records_action` 打印 `each.path`（已不存在）。
  - `QueryRedundantFileScript` 用 `query_file_by_id`、`query_repository_by_id`、`record.path`、`record.file_id`、`record.directory_id`、`dir_physical_path` 等旧接口。
  - `CancelManagementScript` 用 `repository_instance_path(tag)`、`remove_repository_instance(tag)` 旧单参数接口。
  - `QuerySizeScript` 用 `query_repository_size`（已不存在）。
  - `QueryDirectoryFileRecordsExistenceScript` 用 `FileRecord.get_dir_file_instances`、`record.path`、`record.compute_md5`（已不存在）。
- `scripts/base.py`：
  - `_get_valid_repository_instances_paths` 里 `path` 未定义、`reset_management_path` 已不存在。
  - `_query_safely_delete_file_records` 用 `record.file_id` 和 `record.path`。
  - `_delete_file_records` 调用 `delete_file_records(file_ids=...)`，实际签名是 `file_records`。
- `database/database.py`：`query_common_md5_files` 抽象签名带 `file_records` 参数，而 `qrf` 以无参调用；`query_common_*` 目前未排除目录节点。
- `database/brute.py`：`initialize_repository_instances` 用 `instance.repository`（不存在）且结构错误；`initialize_file_records` 未重建 `children_id`/路径；`delete_database` 用 `os.rmdir` 无法删非空目录；保存失败回退逻辑会移动不存在的目录。
- `scripts/database.py`：恢复逻辑引用已删除的 `DirectoryRecord`、`ManagementRecord`。
- 命令入口：`lfm` 是 bash 脚本，Windows 下不可直接执行。

## 验证方式

每次改动后至少做：`python -c "import ast,glob; [ast.parse(...)]"` 确认语法；再用临时目录跑一遍受影响命令的最小闭环；测试产物（`.lfm_default_database`、`tmp_smoke_src` 等）用完清理。
