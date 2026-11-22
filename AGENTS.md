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

### 步骤 3：对比/同步分支 + 独立 sync 命令

- 修复数据库非空时的对比逻辑：本地新增入库、冲突覆盖（保留父节点 id）、本地删除后删库记录。
- `mkins` 现在只登记仓库实例；`sync`/`manage` 负责同步，执行前先输出完整变更清单（`+` 新增 / `-` 删除 / `~` 修改 / 匹配数量），用户确认后才逐项执行。
- 修复 `.lyl232fm/info` 的 key 一致性与调试输出。

### P1：脚本迁移

- `qrf` 查重迁到新模型：缺 MD5 的文件先计算后更新，随后按 size+md5 分组询问保留哪条；目录节点不参与查重。
- `size`、`fin`、`fis`、`qde`、`cm` 迁到新模型；`fid` 已移除（`dir_path` 属性废弃）。

### P1：备份恢复

- `dump_db` / `init_db <备份目录>` 直接复用主库四个 csv 文件；`Database` 新增 `dump_database` / `restore_database`。
- 修复 `delete_database` 用 `os.rmdir` 删不掉非空目录、`initialize_database` 重复执行报错。

当前可跑通的主流程：`init_db -> mkrepo -> mkins -> sync -> fr / ls / qrf / size / fin / fis / qde / cm / dump_db / init_db`。

## 待办（下一步按此顺序）

1. **P1 存储**：把主库四个 csv 改成 JSONL（每行一条记录），弃用手写 `,`、`/` 分隔符；修改时间直接用 `getmtime` float 或 `st_mtime_ns`，去掉 `strftime`/`mktime` 往返。
2. **P2 健壮性**：`assert + SelfRaisingError` 改显式 `raise`（`python -O` 会跳过 assert）；落盘改临时文件 + 原子 rename；命令与文档统一（`lfm.bat`/`lfm.ps1`、readme 中 `repoins` 与代码 `mkins`、补充 sync 说明）；清理死代码；修复小 bug。

## 已知遗留问题（迁移未完成点）

- `database/brute.py`：
  - `query_file_record_split_path` 仍会把仓库根记录名拼进路径，`scripts/base.py` 的 `_find_single_file_in_repository_instance_paths`（“从其他实例复制文件”路径）依赖它，需要改为跳过根记录或直接复用 `file_record_path` 缓存。
  - `initialize_repository_instances` 用 `instance.repository`（不存在）且 key 结构错误；`initialize_file_records` 未重建 `children_id`/路径。这两个方法现在已不被脚本调用（恢复走 `_load_image_from_file`），属死代码，后续清理或删除。
  - `save_current_image_to_database` 仍非原子：首写主库时若 main 不存在会有边界问题，失败回退会移动不存在的目录（P2 处理）。
- `scripts/database.py`：重写后残留未使用的 import（`FileRecord`、`Repository`、`RepositoryInstance`、`RunTimeError`），可后续清理。
- 命令入口与文档：`lfm` 是 bash 脚本，Windows 下不可直接执行；readme 中 `repoins` 与代码 `mkins` 不一致，且未说明 `sync`/`manage`。

## 验证方式

每次改动后至少做：`python -c "import ast,glob; [ast.parse(...)]"` 确认语法；再用临时目录跑一遍受影响命令的最小闭环；测试产物（`.lfm_default_database`、`tmp_smoke_src` 等）用完清理。
