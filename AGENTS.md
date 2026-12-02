# Lcollect 归档 / 交接文档

> 本文档是后续开发时与 Codex agent 沟通的统一依据。开始任何改动前先读本文档和 `TODO.md`。后续待办以 `TODO.md` 为准。

## 项目目标

这是一个 Python 文件记录工具：管理多个物理介质上的备份，查询重复文件并用 MD5 确认，重复时可通过命令行删除以尽量保持一致。原来用 MySQL，现已改为纯文本存储，当前后端是 `database/brute.py` 的 `BruteDatabase`。

## 设计约定（必须遵守）

1. 个人使用，规模最多上百万条记录，数据可完全放内存。
2. 磁盘上用树结构存储：目录和文件都记成 `FileRecord`，目录通过 `children_id` 挂子记录；**不存完整路径**，加载后在内存中展开成路径。
3. `FileRecord` 只做纯数据记录：`file_record_id`、`directory_file_record_id`、`children_id`、`name`、`suffix`、`size`、`modified_time`、`md5`。路径信息放在 `BruteDatabaseImage.file_record_path`（id -> 仓库内相对路径），不放在 Record 上。
4. 命令只修改内存镜像，不直接动物理文件；需要改动物理文件时走独立的“同步”命令（`sync`/`manage`），执行前先输出完整变更清单（新增/删除/修改/冲突），用户逐行确认后才执行。
5. 保持纯文本存储，不引入服务型数据库；删除操作保守，逐条询问。
6. 改动规范：小步提交，每步代码量尽量 200 行以内；只做必要逻辑修改，不做等价改写；代码格式和风格优化放到后期；改完跑测试。

## 当前存储与实现要点

- 落盘为 `main/` 下五个 JSONL 文件：`repositories.jsonl`、`repository_root.jsonl`、`repository_instance.jsonl`、`file_record.jsonl`、`file_move.jsonl`，每行一条 JSON。
- JSONL 字段用短键：仓库 `n`(name)/`d`(desc)；仓库根 `n`/`r`(root_file_id)；实例 `r`(repo)/`i`(instance)/`p`(path)；文件 `id`/`n`(name)/`s`(suffix)/`z`(size)/`t`(modified_time)/`d`(directory_file_record_id)/`m`(md5)。
- 读取端兼容旧的完整长键（如 `name`/`desc`/`file_record_id`），下次保存会重写为短键。
- `modified_time` 直接用 `os.path.getmtime` 的 float，不经过 `strftime`/`mktime` 往返；仅展示时在 `FileRecord.modified_date` 里格式化。
- `save_current_image_to_database` 原子写：先写 `temp_backup` 暂存目录，再把当前 `main` 复制为 `backup`（上一代快照），最后用 `os.replace` 逐个替换 `main`；失败用 `backup` 回滚。`_write_image_to_directory` 在 `BruteDatabaseImage` 上，`_get_data_base_file_paths` 是模块级函数。
- 文件移动指针 `file_move.jsonl` 短键：`o`(旧文件记录ID)/`n`(新文件记录ID)/`c`(是否确定)。旧记录不删除，指针串成链表，同步时按链尾路径移动；删除文件记录时级联删除整条移动链表。
- 所有校验用显式 `raise`，不用 `assert + SelfRaisingError`，`python -O` 下依然生效。
- 交互输入统一去空白和 BOM 后再匹配（`scripts/base.py::_normalize_input`）。
- 仓库描述只要求非空字符串，允许空格；仓库名仍用 `name_single_character_check`。
- 数据库配置：项目根目录 `database_config.json`（被 gitignore），缺失时回退到 `{'database': 'brute', 'data_base_root_path': '%.lfm_default_database'}`。

## 前后端分层

- `base/`、`error/`、`database/`：领域模型与纯文本存储。
- `backend/`：与界面无关的业务逻辑（禁止 `input`/`print`），供 CLI 与 GUI 两个前端共用。
- `scripts/`：命令行前端，入口 `scripts/cli.py` 与 `scripts/__main__.py`。
- `gui/`：GUI 前端，入口 `gui/__main__.py`。
- 入口：`python run.py` 与 `python -m scripts` 等价；`run.py` 只转发到 `scripts.cli.main`；GUI 用 `python -m gui`。

## 后端门面（已实现）

- `backend/application.py`：`FileManagerApp` 门面 + `Callbacks` 回调协议（`confirm`/`choose`/`notify`/`progress`）、`Option`、`human_readable_size`；仓库/实例 CRUD、同步、安全删除、查重去重、qde、dump/restore/clear 等业务逻辑都在这里。
- `backend/config.py`：配置解析/加载/打开数据库，兼容 BOM；`backend/sync.py`：`SyncDiff` + `compute_sync_diff`；`backend/redundant.py`：按大小/MD5 分类、按记录找物理实例。
- `scripts/common.py`、`scripts/database.py` 是薄 CLI 适配层；`scripts/base.py` 提供 `TerminalCallbacks` 把回调协议接到终端。
- 检查目录(qde) 拆成 `plan_directory_existence`（按大小先分类出「确定不在库」和「碰撞待确认」）与 `apply_directory_existence`（按用户选择执行），GUI 在主线程询问后再后台执行。
- 移动感知同步：`SyncPlan` 增加 `moves_to_apply`（已知移动）与 `move_candidates`（按大小配对的疑似移动）；门面提供 `record_file_move` / `move_local_file` / `confirm_move_candidate_by_md5`，CLI 逐条询问，GUI 在同步向导中列出「移动 / 疑似移动」。

## GUI 现状

- 主窗口 `gui/main_window.py`：左侧仓库树，顶部常驻「新建仓库」「登记实例」按钮，右键 mkrepo / mkins / sync / cm / rm；右侧文件记录表（相对路径、大小、修改时间、MD5 值），表格上方显示当前仓库的名字、描述、总大小；搜索框对应 fin / fis，旁边有「搜索」「重置」按钮。
- 工具栏：刷新、查重 (qrf)、检查目录 (qde)、数据库（下拉：导出 dump_db / 恢复备份 restore / 清空 clear_db）。
- 同步向导 `gui/sync_dialog.py`：把「新增/删除/修改/移动/疑似移动」列成可勾选表，每行可选动作；新增/修改默认「不计算MD5」；执行前确认，后台线程执行；删除本地文件后先列出空目录再确认删除；动作下拉框忽略滚轮事件。
- 查重 `gui/redundant_dialog.py`：两个 Tab（同大小未计算 MD5 / 完全重复 MD5），每个大小组一个独立表格并加粗标题分隔；同大小未计算 MD5 的每组带勾选框，可选择为哪些组计算 MD5；删除数据库记录保留二次确认。
- 检查目录：`gui/qde_confirm_dialog.py` 在碰撞时列出文件并询问是否算 MD5，`gui/qde_result_dialog.py` 用左右两个自适应表格展示结果（在库/不在库）。
- 文件表模型 `gui/file_table_model.py`：`QAbstractTableModel` 虚拟化渲染，支持大量记录。
- 线程与一致性：`gui/workers.py` 用 QThread 跑耗时操作，完成/进度回调绑定主线程 QObject 方法，progress 支持取消；`gui/qt_callbacks.py` 把 notify/progress 接到 Qt；同一时刻只持有一个打开的数据库镜像，操作后刷新视图。
- 错误处理：`OperationError` -> 警告对话框，`ArgumentError` -> 输入校验提示，未知异常 -> 错误对话框。

## 已完成（历史记录）

### 历史迁移

- 步骤 1-3：修复 brute 数据往返、本地扫描 + 路径入镜像、对比/同步分支 + 独立 sync 命令。
- P1 脚本迁移：`qrf`/`size`/`fin`/`fis`/`qde`/`cm` 迁到新模型，`fid` 移除。
- P1 备份恢复：`dump_db` / `init_db <备份目录>` 复用主库四个文件。
- 主流程可跑通：`init_db -> mkrepo -> mkins -> sync -> fr/ls/qrf/size/fin/fis/qde/cm/dump_db/init_db`。

### 存储与脚本收尾

- 存储切 JSONL + 短键；读取兼容长键。
- `assert + SelfRaisingError` 改显式 `raise`。
- 落盘改临时目录 + 原子 rename，修复回退 bug；写盘逻辑归位到 `BruteDatabaseImage`。
- Windows 入口 `lfm.bat` / `lfm.ps1`；readme 与文档统一。
- 输入确认去 BOM；仓库描述允许空格；`fin`/`fis`/`qrf` 自动建库。
- 清理死代码：`database/mysql.py`、`initialize_*`、`FileRecord.__INSTANCE`、`get_file_paths_of_dir`、`all_repositories`、迁移后遗留的 `SingleTransactionScript`/`FileMD5ComputingScript` 等。
- 修复 `query_file_record_split_path` 根目录名泄漏；`ClearDataBaseScript` 增加 `q` 退出。
- `dump_db` 允许输出到「不存在或为空的目录」。

### 后端门面迁移

- 新增 `backend/application.py` 门面 + 回调协议，`scripts` 迁移为薄适配层。
- 修复安全删除逻辑：按 `same_ids - deleting_ids` 判定记录是否安全。
- qde 由「直接算 MD5」改为「先比大小、有碰撞再问是否算 MD5」。

### GUI 实现

- 入口 `python -m gui`；主窗口、同步向导、查重、目录检查等对话框均已实现（见「GUI 现状」）。
- 跨线程信号槽修复：Worker 完成/进度回调改为绑定主线程 QObject 方法，避免在工作线程操作 UI 导致卡死。

### 文件移动追踪

- 新增 `file_move.jsonl` 表与 `FileMove` 模型，`BruteDatabase` 支持指针增查改与链尾解析，落盘兼容旧库（缺失该表按空处理）。
- 同步改为移动感知：区分「已知移动（应用）」「疑似移动（询问确认）」「剩余差异」；CLI 与 GUI 同步向导均接入。
- 删除文件记录时级联删除整条移动链表，避免悬挂指针。

## 待办

后续待办统一以 `TODO.md` 为准（用户已新增需求，请勿在此重复或与之冲突）。

## 开发环境与验证

- 依赖见 `requirements.txt`（tqdm、PySide6），Python 3.11+；使用本机自己的 Python/conda 环境即可，不要硬编码环境名。
- 每次改动后必须 `python run_tests.py` 全绿（当前 42 用例，含 backend 用例）。
- 语法检查：`python -c "import ast,glob; [ast.parse(open(f, encoding='utf-8').read()) for f in glob.glob('**/*.py', recursive=True)]"`。
- 测试产物（`.lfm_default_database`、临时目录）用完清理。
