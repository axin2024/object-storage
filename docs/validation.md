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

以下用例于 2026-11-26 在独立 MySQL 8.4.13 上复跑。表中入口分别指[租户与桶权限测试](../internal/metadata/access_integration_test.go)、[上传配额与过期测试](../internal/metadata/uploads_integration_test.go)和[网关集成测试](../internal/gateway/native_integration_test.go)。

| 用例 | 实测结果 | 测试入口 |
| --- | --- | --- |
| AC-01 | 两个租户建立同名桶，列表分别返回本租户的桶编号。 | 租户与桶权限 |
| AC-02 | 桶级只读凭据中止同桶上传时返回 `ErrForbidden`。 | 上传配额与过期 |
| AC-03 | 三分片上传在第 2 片断开后，已传列表仍有第 1、3 片。补传第 2 片即可继续。 | 网关集成 |
| AC-04 | 过期会话拒绝完成。清理后回读状态为 `expired`、预留归零，并填有结束时间。 | 上传配额与过期 |
| AC-05 | 两个并行完整清单返回同一版本。提交后丢失回执也可重试。 | 网关集成 |
| AC-06 | 缺少第 2 片时返回 409、`MISSING_PARTS` 和编号 2。同一会话仍可补传。 | 网关集成 |
| AC-07 | `bytes=100-199` 返回 206，100 字节与源数据切片相同。 | 网关集成 |
| AC-08 | 起始偏移在文件末尾时返回 416，响应头为 `Content-Range: bytes */12582912`。 | 网关集成 |
| AC-09 | 三个分片各有两份大小与摘要校验通过的副本，分布在不同节点目录。 | 网关集成 |
| AC-10 | 写入门槛为二、只剩一个节点时返回 503，待续传清单没有该次分片。 | 网关集成 |
| AC-11 | 一份副本损坏后，通过另一份校验过的副本恢复两份健康副本。报告保留巡检时间和尝试编号。 | 网关集成 |
| AC-12 | 所有源损坏时巡检返回 `unrecoverable`、健康副本数为零，对应范围读取返回 503。 | 网关集成 |
| AC-13 | 删除标记生效后当前地址返回 404。授权账号按历史版本下载，摘要与原版一致。 | 网关集成 |
| AC-14 | 清理到期版本时仍保留另一活动版本引用的分片，该版本仍可读取。 | 网关集成 |
| AC-15 | 报告列出 12 MiB 逻辑数据和 24 MiB 健康物理副本。 | 网关集成 |
| AC-16 | 两个 8 MiB 预留并发竞争租户剩余容量，只有一个会话被接受。 | 上传配额与过期 |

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

## v2.0.0 跨站演练

Windows amd64 和 MySQL 8.4.13。源站与备站使用不同数据库和数据目录，网关和存储节点独立启动。测试对象和请求来自合成租户。 [2.0 需求与用例](requirements/08-跨站容灾与恢复演练-prd.md)

| 用例 | 实测操作与结果 |
| --- | --- |
| A1 | 两端分别签发和核验配对邀请。确认后规则修订为 2，主站写入代际为 1，备站的写入被拒绝。 [配对测试](../internal/metadata/replication_sites_integration_test.go) |
| A2 | 以已绑定的目标桶反向发起另一条绑定请求，拒绝形成循环。 [配对测试](../internal/metadata/replication_sites_integration_test.go) |
| A3 | 第 8 片发送 1,024 字节后断开并重启网关。备站列出唯一缺片 8，重试只发该片，备站下载 56,320 字节的摘要与源相同。 [断点测试](../internal/gateway/replication_integration_test.go) |
| A4 | 第 2 个版本的删除标记先到，确认水位保持 0。补齐正文后按顺序推进至 2。 [顺序测试](../internal/gateway/replication_integration_test.go) |
| A5 | 有效期限内并发执行到期回收，原版本仍可读取，摘要与原 12 MiB 样本相同。 [归档测试](../internal/gateway/native_integration_test.go) |
| A6 | 冻结与回收并发，生效冻结阻止回收。同一凭据审批被拒，独立管理员审批留下原申请与审批记录。 [归档测试](../internal/gateway/native_integration_test.go) |
| A7 | 完整水位 3 的两站清单包含两个可读版本和一个删除标记，清单摘要一致，隔离 ZIP 解出对象字节与原样本一致。 [恢复测试](../internal/gateway/replication_integration_test.go) |
| A8 | 人为损坏备站一份物理共享分片，两个引用它的对象标记受损，恢复点报告无法完整恢复。 [介质故障测试](../internal/gateway/replication_integration_test.go) |
| A9 | 原站重新接入后，用旧代际续传已开启的上传被拒绝，HTTP 409 `WRITE_EPOCH_CONFLICT`。 [写端隔离测试](../internal/gateway/failover_integration_test.go) |
| A10 | 仅提供已知水位 104 时允许预览缺口，直接提升返回 409。取得签名隔离凭据但遗漏缺口确认时返回 422，并指出 `accepted_gap`。 [隔离证明测试](../internal/gateway/failover_integration_test.go) |
| A11 | 提升备站到代际 2 后写入 105、106。两站核对原 100 个版本和两个新增版本，清单摘要相同。再切回原站得到代际 3，原备站接收第 107 个序号。 [回切测试](../internal/gateway/failover_integration_test.go) |
| A12 | 第 106 个版本反向传输中断。重新启动发送端与接收网关，从持久化水位 105 续传至 106，版本 106 仅登记一次。 [反向续传测试](../internal/gateway/failover_integration_test.go) |
| A13 | 源站最后确认 104，备站恢复点水位 100。提升回执记录 101–104，旧站重新接入后将这些版本隔离。Chrome 工作台分两页回读 1–100，下载第 2 页 ZIP，回切后核对代际 3、处理水位 107 和无缺口水位 100。 [切换全过程](../internal/gateway/failover_integration_test.go) · [工作台回读](results/dr-workbench.json) · [演练回执](results/dr-exercise.json) |
| A14 | 双站各 100,000 个版本、各 20 GiB 数据，按每秒 10 MiB 定速写入。90 秒采样内 90 个版本复制成功，复制滞后 P95 为 0.678 秒，拒绝数和超时数均为 0。 [逐请求记录](results/dr-load.json) |

用公开发行的 Windows v1.1.0 写入版本 1 后将同一数据库由结构 5 升级到 10，再用新版从原节点读取。随后将数据库备份与三个节点目录恢复到隔离环境。升级和恢复的版本号均为 1，读取摘要均为 `755c07cadeb0f9a091b3a33ab777f0cc3211e114b4c2af15eeebf32df9055f33`。 [复现脚本](../scripts/test-mysql.ps1)

### 跨站容量口径

2026-11-27，在 Intel Core Ultra 7 155H（22 个逻辑处理器）、Windows amd64、Go 1.26.0 和 MySQL 8.4.13 上实测。双站各自运行网关、使用独立节点目录，同一个 MySQL 进程内使用两个独立数据库。站间链路经双向各 1 Gbit/s 的限速回环 TCP 代理。

基线通过 API 写入和复制 320 个 64 MiB 对象及一个空对象，再预置 99,679 条空对象版本。测试回读双站版本计数、磁盘字节数和真实对象样本摘要。20 秒预热后每秒提交一个 10 MiB 对象，持续 90 秒，共 900 MiB。复制滞后从主站版本提交计算到备站提交回执，记录 1,431 次 HTTP 请求、最高 2 并发和 0 个失败请求。结束时备站处理水位为 100,110。该测量的数据库和磁盘位于同一主机，网络用软件限速，基线空对象用合成数据预置。

```powershell
./scripts/test-mysql.ps1 -MySQLBin C:/mysql/bin -Scenario DisasterLoad -EvidenceDirectory .local/dr-load
./scripts/test-mysql.ps1 -MySQLBin C:/mysql/bin -Scenario Integration -BrowserExecutable 'C:/Program Files/Google/Chrome/Application/chrome.exe' -PlaywrightModule C:/tools/node_modules/playwright
```
