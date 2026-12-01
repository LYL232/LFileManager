# Lcollect 归档 / 交接文档

> 本文档是后续开发时与 Codex agent 沟通的统一依据。开始任何改动前先读本文档和 `TODO.md`。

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

- 落盘为 `main/` 下四个 JSONL 文件：`repositories.jsonl`、`repository_root.jsonl`、`repository_instance.jsonl`、`file_record.jsonl`，每行一条 JSON。
- JSONL 字段用短键：仓库 `n`(name)/`d`(desc)；仓库根 `n`/`r`(root_file_id)；实例 `r`(repo)/`i`(instance)/`p`(path)；文件 `id`/`n`(name)/`s`(suffix)/`z`(size)/`t`(modified_time)/`d`(directory_file_record_id)/`m`(md5)。
- 读取端兼容旧的完整长键（如 `name`/`desc`/`file_record_id`），下次保存会重写为短键。
- `modified_time` 直接用 `os.path.getmtime` 的 float，不经过 `strftime`/`mktime` 往返；仅展示时在 `FileRecord.modified_date` 里格式化。
- `save_current_image_to_database` 原子写：先写 `temp_backup` 暂存目录，再把当前 `main` 复制为 `backup`（上一代快照），最后用 `os.replace` 逐个替换 `main`；失败用 `backup` 回滚。`_write_image_to_directory` 在 `BruteDatabaseImage` 上，`_get_data_base_file_paths` 是模块级函数。
- 所有校验用显式 `raise`，不用 `assert + SelfRaisingError`，`python -O` 下依然生效。
- 交互输入统一去空白和 BOM 后再匹配（`scripts/base.py::_normalize_input`）。
- 仓库描述只要求非空字符串，允许空格；仓库名仍用 `name_single_character_check`。
- 数据库配置：项目根目录 `database_config.json`（被 gitignore），缺失时回退到 `{'database': 'brute', 'data_base_root_path': '%.lfm_default_database'}`。

## 前后端分层与 GUI 设计（当前接手主线）

### 分层

- `base/`、`error/`、`database/`：领域模型与纯文本存储，保持不动。
- `backend/`：与界面无关的业务逻辑（禁止 `input`/`print`），供 CLI 与 GUI 两个前端共用。
- `scripts/`：命令行前端，含入口 `scripts/cli.py` 与 `scripts/__main__.py`。
- `gui/`：GUI 前端，当前仅占位，见下方设计。
- 入口：`python run.py` 与 `python -m scripts` 等价；`run.py` 只转发到 `scripts.cli.main`。

### 本轮已完成的整理

- 命令行入口、参数解析、配置解析、命令分发已从 `run.py` 迁入 `scripts/cli.py`。
- `backend/` 已有：`config.py`（配置解析/加载/打开数据库，兼容 BOM）、`sync.py`（`SyncDiff` + `compute_sync_diff`）、`redundant.py`（按大小/MD5 分类、按记录找物理实例）。
- `scripts` 已改为调用上述 backend 逻辑，删除重复实现。
- `gui/__init__.py` 仅占位，无实现。
- 测试从 32 增至 37 例，全绿。
- `backend/application.py` 门面 + 回调协议已实现，`scripts` 已迁移到门面（详见“后端门面”一节）。

### 已确认的设计决策

- GUI 框架：PySide6。
- 界面语言：中文。
- 主界面：单窗口 + 左右分栏（左侧仓库树，右侧文件记录表）。
- 两个前端并行：CLI 与 GUI 都调用同一套 backend 逻辑，只是交互方式不同。

### 后端门面（下一步必须先做）

在 `backend` 增加操作门面（建议 `backend/application.py` 的 `FileManagerApp`），包装一个 `Database`，把每个命令变成返回结构化结果的方法，例如 `list_repositories` / `create_repository` / `remove_repository` / `sync_instance`（先算差异再应用）/ `query_redundant` / `delete_file_records` 等。

交互点用回调协议接出（CLI 用终端实现、GUI 用对话框实现）：

- `confirm(message) -> bool`
- `choose(prompt, options) -> selection`
- `notify(message)`
- `progress(done, total)`（支持取消）

要求：先把现有 `scripts/common.py` 中混在脚本里的交互式决策流程（同步应用、安全删除、查重去重、qde 等）迁移到该门面，同时保持 CLI 现有行为与所有测试不变；迁移完成并全绿后再开始写 GUI 代码。

### GUI 设计

- 主窗口：左侧仓库树（仓库 -> 实例，右键提供 mkrepo / mkins / sync / cm / rm）；右侧文件记录表（相对路径、大小、修改时间、MD5 是否已计算），顶部搜索框对应 fin / fis，工具栏放 fr / size / qrf / qde / dump_db / clear_db；底部状态栏显示数据库位置与进度。
- 同步（sync/manage）：独立对话框或向导，把 backend 算出的「新增/删除/修改/匹配」列成可勾选表，支持逐项选择动作，用户确认后才执行，保持“先出完整变更清单、逐行确认”的保守风格。
- 查重（qrf）：专门视图，按大小/MD5 分组展示重复组，复选框选择保留项，删除只作用于数据库记录，并保留二次确认。
- 线程与一致性：MD5 计算、同步、qde 等耗时操作放后台线程，UI 只消费 progress 回调并支持取消；同一时刻只持有一个打开的数据库镜像，操作后刷新对应视图。
- 错误处理：`OperationError` -> 警告对话框，`ArgumentError` -> 输入校验提示，未知异常 -> 错误对话框。

### 接手步骤（顺序）

1. 先实现 `backend/application.py` 门面 + 回调协议，并把 `scripts` 迁到门面上，跑通 `python run_tests.py`（保持全绿，37 例）。（已完成）
2. 只读浏览：仓库树 + 文件表 + 搜索（ls / fr / fin / fis / size）。（已完成）
3. 低风险写操作：mkrepo / mkins / rm / cm / dump_db / clear_db。（已完成）
4. 同步向导与查重去重（sync / qrf / qde，含进度与后台线程）。（已完成）

## 已完成（历史迁移 + 本轮收尾）

### 历史迁移

- 步骤 1-3：修复 brute 数据往返、本地扫描 + 路径入镜像、对比/同步分支 + 独立 sync 命令。
- P1 脚本迁移：`qrf`/`size`/`fin`/`fis`/`qde`/`cm` 迁到新模型，`fid` 移除。
- P1 备份恢复：`dump_db` / `init_db <备份目录>` 复用主库四个文件。
- 主流程可跑通：`init_db -> mkrepo -> mkins -> sync -> fr/ls/qrf/size/fin/fis/qde/cm/dump_db/init_db`。

### 本轮收尾

- 存储切 JSONL + 短键。
- `assert + SelfRaisingError` 改显式 `raise`。
- 落盘改临时目录 + 原子 rename，修复回退 bug；写盘逻辑归位到 `BruteDatabaseImage`，路径助手提为模块函数。
- Windows 入口 `lfm.bat` / `lfm.ps1`；readme `repoins` -> `mkins`，补 `sync`/`manage` 与配置说明。
- 输入确认去 BOM。
- 清理死代码：删 `database/mysql.py`、`initialize_*`、`FileRecord.__INSTANCE`、`get_file_paths_of_dir`、未用 import。
- 修复 `query_file_record_split_path` 根目录名泄漏（改为复用 `file_record_path` 缓存）。
- 默认数据库配置缺失时回退到内置默认。
- 仓库描述允许空格。
- `fin`/`fis`/`qrf` 补上自动建库，与其它查询命令一致。
- 测试套件：`run_tests.py` + `tests/`，37 个用例。

### 后端门面迁移（本轮）

- 新增 `backend/application.py`：`FileManagerApp` 门面 + `Callbacks` 回调协议（`confirm`/`choose`/`notify`/`progress`）、`Option`、`human_readable_size`。
- `scripts/common.py`、`scripts/database.py` 改为薄 CLI 适配层，仓库/实例 CRUD、同步、安全删除、查重去重、qde、dump/restore/clear 等业务逻辑全部委托给门面。
- `scripts/base.py` 增加 `TerminalCallbacks`（把回调协议接到终端），`query_actions` 增加返回值，`human_readable_size` 复用 backend 实现。
- 修复安全删除逻辑：原实现会把“无备份”记录重复加入待删列表，删除时触发 KeyError；现按 `same_ids - deleting_ids` 判定记录是否安全。
- 37 个测试全绿。

### GUI 实现（本轮）

- 入口：`python -m gui`（`gui/__main__.py`），主窗口 `gui/main_window.py`。
- 左侧仓库树（仓库 -> 实例，右键 mkrepo / mkins / sync / cm / rm）；右侧文件记录表（相对路径、大小、修改时间、MD5 是否已计算）；顶部搜索框对应 fin / fis；工具栏放 fr / size / qrf / qde / dump_db / clear_db；底部状态栏显示数据库位置与进度。
- 同步向导 `gui/sync_dialog.py`：把 backend 算出的「新增/删除/修改」列成可勾选表，逐项可选动作，确认后在后台线程执行；查重 `gui/redundant_dialog.py`：按大小/MD5 分组，勾选删除数据库记录并保留二次确认。
- 回调桥 `gui/qt_callbacks.py`：把 notify/progress 接到 Qt；后台任务 `gui/workers.py` 用 QThread 执行耗时操作，progress 支持取消。
- 错误处理：`OperationError` -> 警告对话框，`ArgumentError` -> 输入校验提示，未知异常 -> 错误对话框。

## 旧待办（GUI 主线完成后继续）

1. 删除死代码 `Database.all_repositories` / `BruteDatabase.all_repositories`（无调用者，确认后删）。
2. 规模验收：用接近百万条记录测一次加载、展开路径、落盘耗时，确认内存方案可接受。
3. （可选）更强一致性：四个 JSONL 的跨文件原子替换仍有一小窗口；如需“全有或全无”，可改成“世代目录 + 指针文件”。
4. `ClearDataBaseScript` 默认导出目录已存在时会循环询问，可加更明确的退出/覆盖选项。（已完成：增加 `q` 退出）
5. 清理 `scripts/base.py` 迁移后遗留的 `SingleTransactionScript` / `FileMD5ComputingScript` 及其方法（现无调用者，确认后删）。（已完成）

## 验证方式

- 每次改动后必须 `python run_tests.py` 全绿（当前 37 用例，含 backend 用例）。
- 语法检查：`python -c "import ast,glob; [ast.parse(open(f, encoding='utf-8').read()) for f in glob.glob('**/*.py', recursive=True)]"`。
- 测试产物（`.lfm_default_database`、临时目录）用完清理。
