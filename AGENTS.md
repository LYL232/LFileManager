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
- 测试套件：`run_tests.py` + `tests/`，32 个用例。

## 待办（剩余）

1. 删除死代码 `Database.all_repositories` / `BruteDatabase.all_repositories`（无调用者，确认后删）。
2. 规模验收：用接近百万条记录测一次加载、展开路径、落盘耗时，确认内存方案可接受。
3. （可选）更强一致性：四个 JSONL 的跨文件原子替换仍有一小窗口；如需“全有或全无”，可改成“世代目录 + 指针文件”。
4. `ClearDataBaseScript` 默认导出目录已存在时会循环询问，可加更明确的退出/覆盖选项。

## 验证方式

- 每次改动后必须 `python run_tests.py` 全绿（当前 32 用例）。
- 语法检查：`python -c "import ast,glob; [ast.parse(open(f, encoding='utf-8').read()) for f in glob.glob('**/*.py', recursive=True)]"`。
- 测试产物（`.lfm_default_database`、临时目录）用完清理。
