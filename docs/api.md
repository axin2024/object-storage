# 原生 HTTP API

管理和数据客户端调用携带 `Authorization: Bearer <token>`。租户与凭据关联，桶级令牌的可见范围限于对应存储桶。健康检查和工作台静态页面公开，站间传输使用配对签名。错误正文包含稳定的 `code`。

| 方法与路径 | 操作 |
| --- | --- |
| `GET /healthz` | 检查数据库结构，正常返回 204 |
| `GET /v1/buckets` | 授权桶列表，支持 `after` 与 `limit` |
| `POST /v1/buckets` | 创建桶，包含副本数、写入门槛及保留期 |
| `GET /v1/buckets/{bucket}/uploads` | 会话列表，支持 `state`、`before` 与 `limit` |
| `POST /v1/buckets/{bucket}/uploads` | 开始上传，字段 `object_key` 和可选 `planned_bytes` |
| `GET /v1/uploads/{id}` | 状态、确认和预留字节、到期时间及已发布版本 |
| `DELETE /v1/uploads/{id}` | 中止会话并释放预留 |
| `GET /v1/uploads/{id}/parts` | 确认分片，支持 `after` 与 `limit` |
| `PUT /v1/uploads/{id}/parts/{number}` | 上传分片，需 Content-Length，可传 `X-Checksum-SHA256` |
| `POST /v1/uploads/{id}/complete` | 提交分片清单与可选 `expected_version` |
| `GET /v1/buckets/{bucket}/objects` | 按 `prefix`、`versions=true`、`cursor` 与 `limit` 枚举 |
| `GET /v1/buckets/{bucket}/object` | 通过 `key` 与可选 `version_id` 读取对象 |
| `HEAD /v1/buckets/{bucket}/object` | 读取大小、摘要、版本和创建时间 |
| `DELETE /v1/buckets/{bucket}/object` | 添加删除标记，可指定 `expected_version` |
| `GET /v1/buckets/{bucket}/integrity` | 通过 `key` 与可选 `version_id` 查询巡检状态 |
| `GET /v1/buckets/{bucket}/object-report.json` | 桶管理员导出固定对象版本、巡检结果、副本节点及用量 |
| `GET /v1/buckets/{bucket}/delete-batches` | 列举当前凭据的删除回执，支持 `before` |
| `PUT /v1/buckets/{bucket}/delete-batches/{key}` | 保存带版本条件的批量删除选集 |
| `GET /v1/buckets/{bucket}/delete-batches/{key}` | 回读原批次及逐项状态 |
| `POST /v1/buckets/{bucket}/delete-batches/{key}/execute` | 执行未开始项并返回原批次 |
| `GET /v1/usage` | 租户管理者查询用量与副本账目 |
| `PUT /v1/usage/quota` | 租户管理者设置 `quota_bytes` |
| `GET /v1/audit` | 租户审计，支持 `before` 与 `limit` |

## 上传与重试

每会话最多 10,000 个分片，单片最大 128 MiB。空对象使用一个零字节分片。相同片号和摘要返回原确认信息。替换使用 `X-Replace-Part-Revision` 指定上次修订。通过写入门槛的分片才出现在已确认列表。

完成清单示例。省略目标版本允许追加，`0` 要求无活动版本，正整数要求当前版本 ID 相同。回执中的 `version_id` 与 `revision` 分别表示全局版本号和键内序号。

```json
{
  "expected_version": 0,
  "parts": [
    {"part_number": 1, "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}
  ]
}
```

连接在提交后中断时，查询原会话或重送相同清单。缺片返回 409 及 `missing_parts` 数组，版本冲突返回 412，过期会话返回 410，副本门槛不足返回 503，租户配额不足返回 507。

## 批量删除

`PUT` 使用客户端指定的 `key` 保存选集。每批最多 50 个不同对象，逐项提交 `object_key` 和必须匹配的正整数 `expected_version`。准备完成后，回执记录 `prepared` 和逐项 `not_started`。相同键和选集可取回原批次，换用不同选集会收到 409。批次按租户、桶、凭据和客户端键隔离。

`execute` 把每项业务结果与游标一起提交。响应中断时先 `GET` 检查同一批次，再对未开始项重送 `execute`。成功项提供删除标记的 ID 和版本序号。失败项返回 `VERSION_CONDITION_FAILED` 或 `NOT_FOUND`。处理失败项时，从当前对象清单重读版本，选取仍需删除的对象后准备新批次。已完成批次可反复查询和重送执行请求，结果保持原样。

## 读取与枚举

按照查询参数编码对象键。服务按 UTF-8 原始字节比较，区分大小写，最长 1024 字节。读取返回 SHA-256 ETag、版本 ID 和长度。支持 `If-Match`、`If-None-Match`、单段字节 `Range` 和强 ETag 的 `If-Range`。有效范围返回 206，越界返回 416 和 `Content-Range: bytes */<size>`。

后续页沿用第一页的桶版本水位和筛选范围。历史模式包含删除标记和已裁剪记录。已裁剪内容返回 410。删除标记作为当前版本时当前对象返回 404，仍保留的历史版本可按版本号读取。

读路径在发送每个片段前验证整个源分片。首片无法获取时返回 503，后续片段无法获取时提前中断响应。客户端可根据长度或摘要检出传输失败。

## 版本报告

按 `key` 与可选 `version_id` 下载 `object-report.json`。报告包含生成时间、执行凭据、逻辑大小、版本摘要、每片最近完成的巡检、各节点副本状态和保留字节。物理账按版本内的不同分片块统计，同一块出现在多个片号时只计一次。跨版本共享块会出现在各自的报告中，租户总量以 `/v1/usage` 为准。工作台可从对象详情下载同一份报告。

## 归档、复制与切换

下表中各桶相对路径以 `/v1/buckets/{bucket}` 为前缀。

| 方法与路径 | 操作 |
| --- | --- |
| `GET /v1/site` | 读取本站标识、区域与签名公钥 |
| `GET /versions/{version}/archive` | 读取当前保留期限、冻结状态和修订 |
| `PUT /versions/{version}/archive` | 传入 `expected_revision`，可设置或延长 `retain_until`，用 `freeze_reason` 冻结版本 |
| `GET /versions/{version}/archive/releases` | 列出解除冻结回执 |
| `POST /versions/{version}/archive/releases` | 传入 `expected_revision` 和 `reason`，申请解除冻结 |
| `POST /versions/{version}/archive/releases/{release}/approve` | 用另一枚管理员凭据审批申请 |
| `GET /replication` | 读取本站角色、对端标识及规则修订 |
| `GET /replication/progress` | 读取处理水位、最后无缺口水位、缺片和待复制情况。有 `-peer-origin` 时返回同配对用途的 `peer_origin` |
| `POST /replication/offer` | 用 `role`、`hash` 和 `peer` 信息签发邀请 |
| `POST /replication/confirm` | 用 `peer_ticket` 和 `expected_revision` 确认对端 |
| `POST /replication/retry` | 按 `source_seq` 重试配置对端的最早未确认版本 |
| `GET /recovery-points` | 按 `before` 和 `limit` 列出恢复点 |
| `POST /recovery-points` | 按 `checkpoint_seq` 和可选 `prefix` 创建待核验恢复点，返回 202 |
| `GET /recovery-points/{point}` | 用 `prefix`、`after` 和 `limit` 分页读取条目 |
| `POST /recovery-points/{point}/verify` | 传入上次返回的 `verified_seq` 和批次 `limit` 续验 |
| `GET /recovery-points/{point}/attestation` | 获取签名清单凭据 |
| `POST /recovery-points/{point}/compare` | 传入 `peer_attestation` 比较对端清单 |
| `GET /recovery-points/{point}/restore.zip` | 按 `prefix` 和 `after` 下载最多 50 个版本的隔离包，下一页使用包内 `manifest.json` 的游标 |
| `GET /replication/exercises` | 按 `before` 和 `limit` 列出切换记录。完成反向追平后隔离时，回执记录确认水位、提升时间和最后一次追平确认时间 |
| `GET /replication/versions/{sequence}?pair=…&site=…` | 在当前凭据有权读的指定桶中，按配对、本站标识和复制序号读取本站版本。已隔离的缺口版本返回 404 |
| `POST /replication/fence` | 传入 `expected_epoch` 和 `reason`，隔离本站写端并签发凭据 |
| `POST /recovery-points/{point}/preview` | 用 `known_source_high_water` 和可选 `isolation_receipt` 预览缺口 |
| `POST /recovery-points/{point}/promote` | 用 `expected_epoch`、`isolation_receipt` 和 `accepted_gap` 提升备站 |
| `POST /replication/rejoin` | 用 `expected_epoch` 和 `promotion_receipt` 将已隔离站转为备站 |

归档解除的申请和审批、切换的隔离、提升和重新接入使用 `Idempotency-Key`。同一个键绑定同一操作和内容。切换输入有误返回 422 `FAILOVER_INPUT` 和 `field`，站点角色、写入代际或恢复水位变化返回 409 `FAILOVER_STATE_CHANGED`，正文附当前规则。指定缺口时，`accepted_gap` 是包含起点和终点的两个序号。无缺口时传空数组。

已配对桶的写端使用当前 `X-Write-Epoch`。代际错误、备站或隔离站提交返回 409 `WRITE_EPOCH_CONFLICT`。`processed_seq` 表示已处理的序号上界，`gap_free_seq` 表示从起始序号连续核实的上界，`retired_gaps` 单列已确认的历史区间。

站间进程向 `/v1/replication/{pair}/checkpoint` 查询确认水位，以 `POST /v1/replication/{pair}/versions/{sequence}` 提交清单、`PUT .../parts/{part}` 发送缺片、`POST .../commit` 登记目标版本。请求使用 `X-Replication-Signature`。分片请求包含 `Content-Length` 和 `X-Content-SHA256`。发送方核实对端签回凭据后保存确认水位。 [运行步骤](disaster-recovery.md)
