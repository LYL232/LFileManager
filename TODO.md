# Lcollect 待办（迁移收尾 + 优化）

## 设计约定（后续改动都遵守）

- 磁盘上用树结构存储：目录、文件都记成 `FileRecord`，目录通过 `children_id` 挂子记录；**不存完整路径**，加载后在内存中展开成路径。
- 所有命令只修改内存中的记录镜像，不直接动物理文件；需要改动物理文件时，走独立的“同步”命令，执行前必须输出完整变更清单，逐行确认后才落地。
- 保持纯文本存储，不引入服务型数据库。

## P0：先修通数据层与最小闭环

- [ ] 修 `BruteDatabase.new_repository_instance`：仓库的第一个实例会因 `repository_instance[仓库名]` 未初始化而报“仓库不存在”，统一走 `_find_repository_instances` 初始化。
- [ ] 修实例序列化顺序：写入用 `实例名/仓库名/路径`、读取却按 `仓库名/实例名` 解析，导致保存后实例名与仓库名对调。
- [ ] 实现真正的 `delete_file_records`：现在只校验存在性就返回，没有从树里删节点；需删除节点并处理 `children_id` 关联（根节点不可删）。
- [ ] 重写 `RepositoryInstance` 的本地扫描（`get_directory_file_records` / `instance_file_records`）：递归生成目录节点和文件节点，不存完整路径，并给每个文件设置 `directory_file_record_id`。
- [ ] 新增独立的“同步”命令（如 `sync`/`manage`）：对比内存镜像与物理目录，先输出新增/删除/修改/冲突的完整清单，逐行确认后才执行；`mkins` 只负责登记实例。

## P1：把剩余脚本迁到新模型

- [ ] 迁移查重 `qrf`：替换 `query_file_by_id`、`query_repository_by_id`、`record.path`、`file_id`、`dir_physical_path` 等旧 MySQL 接口。
- [ ] 迁移 `size`、`fid`/`fin`/`fis`、`qde`、`cm`：替换 `query_repository_size`、`repository_instance_path(tag)`、`remove_repository_instance(tag)`、`compute_md5`、`get_dir_file_instances` 等旧接口。
- [ ] 重做 `dump_db` / `init_db <备份路径>`：恢复逻辑还在用已删除的 `DirectoryRecord`、`ManagementRecord`；按树模型重新实现导出与导入。
- [ ] 存储格式改 JSONL：弃用手写 `,`、`/` 分隔符，每行一条记录、字段自描述，避免路径含 `/`、描述含逗号时切错；仍保持树结构、不存完整路径。
- [ ] 修改时间直接用 `os.path.getmtime` 的 float 或 `st_mtime_ns`，去掉 `strftime` + `mktime` 往返，避免丢亚秒精度和夏令时/时区问题。

## P2：健壮性与清理

- [ ] 把 `assert + SelfRaisingError` 改成显式 `if ...: raise OperationError(...)`，避免 `python -O` 下所有校验失效。
- [ ] 落盘改为“写临时文件后原子 rename”，备份只保留上一版快照；修复 `save_current_image_to_database` 异常回退里移动已删除目录的问题。
- [ ] 命令与文档统一：加 `lfm.bat`/`lfm.ps1`；readme 里 `repoins` 与代码 `mkins` 不一致，并补上 `sync`/`manage` 的说明。
- [ ] 清理死代码：`FileRecord.__INSTANCE`、`get_directory_file_records` 的半成品逻辑、未使用的 import。
- [ ] 修小 bug：`_get_valid_repository_instances_paths` 中 `path` 未定义、`reset_management_path` 已不存在；`ClearDataBaseScript` 默认导出目录已存在时循环询问；`initialize_database` 的 `exist_ok=False` 无法自愈。

## 验收

- [ ] 冒烟：`mkrepo -> mkins -> fr -> ls` 全链路可跑通。
- [ ] 闭环：`qrf` 查重 -> 选择保留 -> 同步命令删除物理文件前有完整 diff 且逐行确认。
- [ ] 备份：`dump_db` 后 `init_db <备份路径>` 能完整恢复。
- [ ] 规模：用接近上百万条记录测一次加载、展开路径和落盘耗时，确认内存方案可接受。

## 暂不处理

- 不引入 sqlite 等数据库：保持纯文本 + 内存树方案；若日后文本全量重写成为瓶颈再单独评估。
