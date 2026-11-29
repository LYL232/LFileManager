# Lcollect 待办（剩余）

## 待办

- [ ] 删除死代码：`Database.all_repositories` / `BruteDatabase.all_repositories`（无调用者，确认后删）。
- [ ] 规模验收：用接近百万条记录测一次加载、展开路径、落盘耗时，确认内存方案可接受。
- [ ] （可选）更强一致性：四个 JSONL 的跨文件原子替换仍有一小窗口；如需“全有或全无”，可改成“世代目录 + 指针文件”。
- [ ] `ClearDataBaseScript` 默认导出目录已存在时会循环询问，可加更明确的退出/覆盖选项。
- [ ] （可选）补充 `qrf` 查重去重的交互闭环自动化测试（当前测试只覆盖了无重复场景，有重复场景此前手动验证过）。

## 已完成（简记）

- 存储 JSONL + 短键、float 时间戳、原子落盘 + backup 回滚。
- `assert` -> 显式 `raise`；输入去 BOM；描述允许空格；`fin`/`fis`/`qrf` 自动建库；默认配置回退。
- 死代码清理（`database/mysql.py`、`initialize_*`、`__INSTANCE`、`get_file_paths_of_dir`、未用 import）。
- 修复 `query_file_record_split_path` 根名泄漏；Windows 入口与文档统一。
- 测试套件：`run_tests.py` + `tests/`，32 用例。
