# 原生 HTTP API

除健康检查和工作台静态页面外，调用需携带 `Authorization: Bearer <token>`。租户与凭据关联，桶级令牌的可见范围限于对应存储桶。错误正文包含稳定的 `code`。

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
