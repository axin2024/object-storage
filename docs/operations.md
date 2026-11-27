# 运行、升级与恢复

## 服务与资源

| 进程 | 环境变量 | 持久化和监听 |
| --- | --- | --- |
| `gateway` | `OBJECT_STORAGE_MYSQL_DSN`、`OBJECT_STORAGE_CLUSTER_KEY` | `-listen`、`-spool`，非回环地址使用 TLS |
| `node` | `OBJECT_STORAGE_NODE_TOKEN` | `-listen`、独占的 `-data`，节点地址限私网 |
| `maintenance` | `OBJECT_STORAGE_MYSQL_DSN`、`OBJECT_STORAGE_CLUSTER_KEY` | `-spool`，后台抢占数据库中的作业 |
| `replicate` | 主站的 `OBJECT_STORAGE_MYSQL_DSN`、`OBJECT_STORAGE_CLUSTER_KEY`、`OBJECT_STORAGE_ACCESS_TOKEN` | `-bucket`、`-peer-origin`、`-spool` |
| `put/get/list` | `OBJECT_STORAGE_ACCESS_TOKEN`、可选 `OBJECT_STORAGE_GATEWAY_URL` | 命令行访问网关 |
| `migrate` | 迁移账号的 `OBJECT_STORAGE_MYSQL_DSN` | 修改指定 MySQL 库 |

以进程管理器为每项服务配置单独账号、目录和重启策略。MySQL 服务端建议用 TLS，DSN 启用受信证书验证。非回环 HTTP 服务需要 `-tls-cert` 与 `-tls-key`。配置带有效主机名的证书，并让节点只对网关及维护进程所在网络开放。

网关每个在途操作至多使用一个临时分片文件，默认 `-spool-slots 32`。按单片 128 MiB 分配临时盘。网关 `-request-timeout` 默认 5 分钟，涵盖完整请求与对象流传输，可根据实际链路提高。节点内部单次片传输限时 2 分钟。进程异常退出后，停机状态下可清理其独立临时目录内残留的文件。

节点按租户、分片摘要与代数定位文件。回收后保留小型代数标记，迟到请求无法恢复旧数据；新引用使用新代数。每次复制先写临时文件再校验和发布。Windows 刷新文件数据，Linux 同时刷新目录项。系统验收覆盖进程中断，需在目标文件系统上另做电源故障演练。

## 容量、巡检与退役

配额覆盖当前版本、保留的历史版本和上传预留；确认及暂存字节单独列示。物理占用按副本保留计算，健康账与待复核账之和等于保留账。共享分片在同一租户下按内容去重，独立对象的逻辑用量仍逐版本计算。

维护进程以有限批次执行过期会话、历史裁剪、块巡检、回收和节点退役。使用 `-once` 获取一次 JSON 报告。巡检结果含块、尝试、目标副本数和已验证数量。目标不足时状态为 `degraded`，当前没有可校验来源时为 `unrecoverable`，之后按退避再次检查。

```sh
./bin/object-storage maintenance -once -batch 32 -spool ./spool/maintenance
./bin/object-storage node-drain-request storage-a 'Replace the storage disk'
./bin/object-storage node-drain-status storage-a
./bin/object-storage node-drain-approve storage-a
```

提交申请后显示 `pending_approval`，节点继续服务。审批后进入 `draining`。回执记录提交理由、时间和 MySQL 认证账户。使用独立的具名账号分配申请、审批和只读查询三类权限。旧命令 `node-drain` 作为审批命令的别名，需先提交申请。

三个角色需要读取迁移状态、节点、退役申请和副本目录。申请角色在 `node_drain_requests` 上额外拥有插入权限。审批角色可以更新 `node_drain_requests` 的 `approved_by`、`approved_at` 以及 `nodes` 的 `state`、`drain_started_at`、`next_drain_at`。服务维护角色继续使用后台迁移所需权限。

退役期间保留节点在线，维护进程先验证或建立活跃替代副本，再移除源副本。当状态为 `retired` 且剩余副本数为零时停止对应进程。如目标副本数超过可用节点数，保持节点并补充容量或节点后重新检查。

历史保留时间从版本被替换时开始计算。物理回收满足参考关系已清空和至少一小时宽限期两个条件。清理只作用于具体代数，回收状态和版本裁剪都有审计记录。

## 备份与恢复

1. 暂停网关写入、后台维护和节点退役，确保备份期间数据与索引均稳定。
2. 使用同版本 MySQL 客户端导出库并启用 `--hex-blob`，保存凭据摘要、对象键等二进制字段。使用专门的受限备份账号，从受控通道传递数据库凭据。
3. 对每个节点的数据目录做文件快照或完整备份，并保护集群密钥、部署配置与 TLS 材料。
4. 在隔离网络恢复数据库和节点目录。将节点监听及认证恢复到备份记录所对应的私有地址。迁移和启动网关后查询历史与当前版本，并由命令行校验下载 SHA-256。
5. 核对桶数、版本数、上传状态、容量、至少一个历史版本和一个当前版本。完成后再恢复外部流量。

```sh
mysqldump --login-path=object-storage-backup --single-transaction --hex-blob --no-tablespaces --set-gtid-purged=OFF object_storage > object_storage.sql
mysql --login-path=object-storage-restore --binary-mode object_storage_restore < object_storage.sql
```

单个库快照与多节点数据目录需要共同保存。完整流程由[隔离 demo](../scripts/test-mysql.ps1) 的 `Demo` 场景验证。

## 升级步骤

暂停写入与维护，完成能回读的备份，再用迁移账号运行新二进制的 `migrate`。迁移状态干净后启动新版本网关和维护进程。按样本版本与摘要确认数据。需要回退时按整套备份恢复旧版数据库与节点目录，保留中断迁移现场供诊断。

从 v1.1.0 升级时先停止跨站相关流程，将结构 5 升级至 10。历史桶保留已有版本序号，迁移后可按桶启用配对。双站运行时分别保存数据库、站点签名身份、节点全部字节和切换记录。恢复旧写端时先将其置于隔离网络。 [跨站部署步骤](disaster-recovery.md)
