# 分布式对象存储与文件服务

面向自托管环境的 Go 对象存储。MySQL 保存租户、上传会话、对象版本和副本索引，独立存储节点保存实际字节。网关提供 HTTP API、命令行和内嵌工作台，维护进程处理巡检、修复、保留期与节点退役。

[快速开始](docs/quickstart.md) · [API](docs/api.md) · [备份与运维](docs/operations.md) · [跨站容灾](docs/disaster-recovery.md) · [验收记录](docs/validation.md) · [版本变更](CHANGELOG.md) · [需求文档](docs/requirements/08-跨站容灾与恢复演练-prd.md)

| 场景 | 能力 |
| --- | --- |
| 分片上传 | 断点续传、容量预留、显式替换、缺片定位、提交重试返回原版本 |
| 对象读取 | 完整摘要验证、单范围下载、条件读取、历史版本和快照分页 |
| 多节点存储 | 跨故障域放置、写入门槛、坏副本隔离、后台修复与退役迁移 |
| 生命周期 | 删除标记、历史版本保留、按引用回收、代数隔离和迟到写入保护 |
| 租户运营 | 桶级权限、短期凭据、版本副本与用量报告、可续办的批量删除回执 |
| 跨站复制 | 双向签名配对，快照接增量，按缺片续传，按源序公开版本和删除标记 |
| 不可变归档 | UTC 保留期限、独立版本冻结和双人解冻回执 |
| 恢复演练 | 按桶或前缀核验恢复点，两站对账，下载隔离恢复包 |
| 物理存储池 | 按站点、介质和故障域放置副本，在切换读路径前从目标池重新读取并校验完整内容 |
| 前缀恢复 | 选择删除前的时刻，由租户申请、管理员批准，恢复到同桶新前缀，逐文件回查版本、冲突和摘要 |
| 切换与回切 | 活动写端隔离、持久代际、显式数据缺口、反向追平与演练报告 |

[存储分层、恢复和费用对账](docs/storage-tiers.md)

[物理存储池配置、工作台入口与 V5 验收](docs/physical-storage-v5.md)

## 在 Windows 试用

准备 Go 1.26、PowerShell 7.4+ 和 MySQL 8.4 二进制目录。以下命令启动隔离数据库、三个节点和工作台，并写入 12 MiB 样本。

```powershell
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin' -Scenario Serve
```

打开终端输出的回环地址，使用本次生成的令牌登录。演示结束按 Ctrl+C 回收临时进程。Linux 与长期部署见[快速开始](docs/quickstart.md)。

## 本地检查

```shell
go test ./...
go vet ./...
node --check internal/gateway/workbench/workbench.js
node --check internal/gateway/workbench/disaster.js
```

完整 MySQL 验收使用隔离测试库。测试、样本数据、版本迁移与测量命令见[验收记录](docs/validation.md)。

项目使用 Apache-2.0 许可证。依赖许可证与合成素材说明见[第三方声明](THIRD_PARTY.md)。
