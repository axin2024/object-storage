# 验收记录与复现

测试边界包括真实 MySQL 8.4、HTTP 存储节点、独立节点数据目录和客户端摘要。隔离演示执行真实命令行、网关和三个节点进程。合成对象的原始字节由测试生成。

## 复现命令

```powershell
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin'
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin' -Scenario Demo -KeepFixture
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin' -Scenario Load -KeepFixture
pwsh -File scripts/test-mysql.ps1 -MySQLBin 'C:\mysql-8.4\bin' -Scenario Demo -PreviousCLI 'C:\fixtures\object-storage-v1.0.0.exe' -KeepFixture
```

默认测试迁移空库并使用真实事务。Demo 创建两租户同名桶、上传 12 MiB 文件、核对容量与字节范围，再恢复 MySQL 和三个节点目录。Load 还包括两个活动副本下的 128 MiB 故障迁移，以及 64 个并发任务读写混合的 1 GiB 样本。两种模式的原始 JSON 报告由 `-KeepFixture` 保存在终端指出的目录中。

## 功能矩阵

| 需求 | 验收场景 |
| --- | --- |
| AC-01、AC-02 | 两租户同名桶列表相互隔离，跨租户下载 404，桶级只读凭据中止上传被拒 |
| AC-03、AC-04 | 三分片第 2 片连接中断后续传，过期会话拒绝完成并释放预留 |
| AC-05、AC-06 | 并发清单只产生一版，缺片返回编号，提交后的响应丢失可以重试 |
| AC-07、AC-08 | `bytes=100-199` 返回 100 字节，越界返回 416 和完整长度 |
| AC-09、AC-10 | 两份副本落到不同节点，单节点且门槛为二时拒绝确认 |
| AC-11、AC-12 | 一份损坏时从健康源修复，所有源损坏时巡检与读取明确报告失败 |
| AC-13、AC-14 | 删除标记隐藏当前对象，历史可按版本下载，清理历史保留共享分片 |
| AC-15、AC-16 | 12 MiB 逻辑用量对应 24 MiB 健康物理副本，并发预留超过限额时只接受一笔 |

另测桶快照分页与版本倒序、原子容量调整、节点退役后目标副本数恢复、晚到写入受回收栅栏限制、空对象和旧结构升级。

## 独立进程与恢复证据

Windows amd64、Go 1.26.0、MySQL 8.4.13 的隔离演示发布版本 1。12 MiB 源文件、普通读取、独立恢复后读取的 SHA-256 均为 `755c07cadeb0f9a091b3a33ab777f0cc3211e114b4c2af15eeebf32df9055f33`。范围请求为 206；另一租户读取为 404；网关工作台入口返回 200。 [演示原始记录](results/demo.json) · [恢复原始记录](results/restore.json)

自动化升级用例覆盖结构 2、3、4 到 5，回读旧上传和版本，并从独立连接续跑已完成首项的删除批次。另用已发布的 v1.0.0 源码构建旧程序，先在结构 4 写入三分片对象，再在原三个节点进程运行时将网关升级到结构 5。HEAD 返回原版本，客户端下载验证原长度和 SHA-256。恢复测试还回读了备份时准备好的批次并验证重试复用删除标记。节点退役由两个不同 MySQL 账号分别申请和审批，第三个只读账号用于复查。

工作台在独立 Chrome 会话验证。浏览器分别丢弃准备响应和执行响应，随后查询原批次。重新登录仍能选中原批次，查询回执时服务端共收到一次执行请求，历史中只有一个删除标记。所选对象版本的下载报告列出 12 MiB 逻辑字节和 24 MiB 健康副本。 [对象报告](results/object-report.json) · [退役审批记录](results/drain-approval.json)

## 互操作测试

| 客户端 | 接口组合 | 已核对的结果 |
| --- | --- | --- |
| Go CLI | 分片 PUT、续传、完成及带版本 GET | 旧版写入的 12 MiB 对象由新版从节点原目录下载，版本与摘要一致 |
| PowerShell HTTP 客户端 | HEAD、范围 GET、跨租户 GET | 版本可回读，100 字节范围返回 206，另一租户读对象和删除批次均返回 404 |
| Chrome 工作台 | 批次准备、确认、刷新找回回执、版本报告下载 | 回执跨登录可查，一次执行产生一个标记，报告可下载 |
| Go 节点客户端 | 摘要验证、巡检、单源修复 | 一份副本损坏后从验证通过的副本补齐，所有源损坏时报告失败 |

可下载[单字节损坏样本](samples/replica-byte-corruption.json)。以下命令把两组字节解码到当前目录并使用同一个原始摘要验证，应依次返回成功和摘要不匹配。

```powershell
$sample = Get-Content docs/samples/replica-byte-corruption.json -Raw | ConvertFrom-Json
[IO.File]::WriteAllBytes((Join-Path $PWD 'fragment.bin'), [Convert]::FromBase64String($sample.original_base64))
[IO.File]::WriteAllBytes((Join-Path $PWD 'fragment-corrupt.bin'), [Convert]::FromBase64String($sample.corrupt_base64))
object-storage verify fragment.bin $sample.original_sha256
object-storage verify fragment-corrupt.bin $sample.original_sha256
```

## 载荷口径

负载程序先并发写入 32 个固定的 16 MiB 对象作为预热。稳定阶段同时发起 32 个读取和 32 个新对象写入，总计 1 GiB。最后并发下载所有 64 个版本，校对各自的原始摘要。报告记录逐对象的版本、字节、耗时、错误分类以及两种阶段的总耗时与 P95。测试请使用隔离专用租户。

对象损坏与节点不可达属于不同验收场景。128 MiB 过程从停止一台持有副本的节点开始，到剩余节点和备用节点均可验证对应摘要为止。

2026-11-26 在同一台 Windows 主机上的三个独立 HTTP 节点进行测量。停止 `storage-a` 后，128 MiB 对象的两份活动副本在 2.634 秒内完成验证，修复期间未报告失去全部可读副本。

| 阶段 | 请求数 | 读写字节 | 总耗时 | P95 | 错误 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 预热 | 32 | 512 MiB | 1.853 秒 | 1.843 秒 | 0 |
| 混合读写 | 64 | 1 GiB | 3.314 秒 | 3.279 秒 | 0 |
| 全量回读 | 64 | 1 GiB | 0.779 秒 | 0.772 秒 | 0 |

全量回读中 64 个版本的 SHA-256 均与原始对象一致。此样本使用本机磁盘和回环网络。 [故障修复记录](results/repair.json) · [负载逐项记录](results/load.json)
