# 存储分层、恢复与费用

在所有同站网关和分层工作进程上挂载相同的两个私有目录。冷层需要持久卷，恢复卷保存有时限的热副本。每个工作进程使用自己的暂存目录。站点之间分别配置卷和费率。

```powershell
object-storage gateway -listen 127.0.0.1:8080 -spool ./gateway-spool -cold-volume ./cold -restore-volume ./restored
object-storage tier-worker -spool ./tier-spool -cold-volume ./cold -restore-volume ./restored
```

先停止旧网关并运行 `object-storage migrate`，再启动新版。没有配置分层卷的站点可继续读取热层对象。备份分层站点时同步备份数据库、节点目录和冷层卷。暂存目录和临时恢复卷仅用于运行期间，重建临时卷时需等待旧恢复窗口结束后重新申请。

## 发布策略

1. 在「分层与费用」为当前桶发布费率。费率包含币种、各层的 GiB 日费率和一次性迁移的 GiB 费率，每次发布生成独立版本。
2. 在对象版本详情设置标签。例如 `{"archive":"yes"}`。标签修改使用完整键值集合。
3. 在分层策略填写键前缀、标签、版本年龄、方向和周期。预览列出完整候选数量、字节和按原因汇总的排除数量，并抽取最多 100 个版本。预计费用按当前费率与候选字节计算，存储按一日计，迁移按一次计。
4. 发布生成独立策略版本和预览凭据。每桶最新版本按周期运行。工作进程重新验证条件、归档锁、复制确认水位和主站代际，再切换有效位置。归档锁当前只由原存储保护，普通分层卷上的等效保护缺少证明，受锁版本会被排除。

分层使用版本号去重，失败后保留原读路径及回执。冷层文件按原版本长度与 SHA-256 重新读回校验。跨站复制、归档保护和恢复点继续使用原节点的块副本。冷层切换后保留这些物理块供容灾使用，容量页的物理副本账和分层费用中的逻辑用量分别对账。复制落后时等待对端确认，旧写端隔离后禁止继续发布迁移结果。

## 冷层下载

桶的读凭据可在版本详情发起恢复并指定 1 分钟至 7 天的可读窗口。完成前重复申请复用同一作业。窗口从校验成功时开始，`GET object` 只在窗口内打开临时副本，响应保留原版本号、摘要和范围读取。窗口到期当即拒绝新下载，定期清理不可访问的临时文件及过时的候选文件。状态可用 `GET /v1/buckets/{bucket}/versions/{version}/tier` 查询。若分层卷不可用，保留原作业回执并按状态重新尝试。

## 对账

报告从既有对象的创建时刻开始计算热层逻辑字节时间，自迁移成功起使用新层级。保留的历史费率按各自有效时间分段，迁移次数和临时恢复用量单独列出。报告区间采用 UTC 左闭右开，截止到实际已发生时间。未配置费率的历史区间没有账单。若切换币种，按币种各自合计。费用端点权限沿用桶管理员凭据。

| 入口 | 方法 |
| --- | --- |
| `/v1/buckets/{bucket}/tier-rates` | GET 当前费率，POST 创建新费率 |
| `/v1/buckets/{bucket}/tier-policy/preview` | POST 预览 |
| `/v1/buckets/{bucket}/tier-policy` | POST 发布 |
| `/v1/buckets/{bucket}/tier-jobs` | GET 作业，支持 `before` 和 `limit` |
| `/v1/buckets/{bucket}/versions/{version}/tags` | PUT 保存标签 |
| `/v1/buckets/{bucket}/versions/{version}/tier/restore` | POST `{"window_seconds":3600}` |
| `/v1/buckets/{bucket}/tier-costs` | GET `from`、`to`（RFC 3339）和可选的 `currency` |
