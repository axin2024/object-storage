'use strict';

const byID = (id) => document.getElementById(id);
const query = (values) => new URLSearchParams(Object.entries(values).filter(([, value]) => value !== undefined)).toString();
const stamp = (value) => value ? new Date(value).toLocaleString('zh-CN', {hour12: false}) : '—';
const MiB = 1024 * 1024;
const labels = {
  physical: '存储池与恢复',
  objects: '对象与版本', uploads: '上传会话', usage: '容量与审计', archive: '版本归档', disaster: '跨站容灾', tiers: '分层与费用',
  open: '可续传', expired: '已过期', aborted: '已中止', published: '已发布',
  healthy: '通过', degraded: '副本不足', unrecoverable: '无可用副本',
  object_published: '发布对象', object_deleted: '添加删除标记', version_pruned: '清理历史版本',
  block_collected: '回收数据块', upload_opened: '开始上传', upload_aborted: '中止上传',
  upload_expired: '会话到期', bucket_created: '创建存储桶', credential_issued: '签发凭据',
  credential_revoked: '撤销凭据', quota_updated: '更新租户容量',
  archive_protected: '设置归档保护', archive_release_requested: '申请解除冻结', archive_release_approved: '复核解除冻结',
  recovery_point_created: '生成恢复点', recovery_point_verified: '核验恢复点',
  failover_fence: '隔离写端', failover_promote: '提升主站', failover_rejoin: '备站重新接入',
};
const nodeLabels = {active: '运行中', draining: '排空中', offline: '离线'};
const replicaLabels = {healthy: '已核验', pending: '待同步', writing: '写入中', corrupt: '损坏', unreachable: '不可达'};
const problems = {
  POOL_CAPACITY_OR_DOMAIN_UNAVAILABLE: '目标池余量或独立故障域不足。调整存储池后重新预演。',
  CHECKSUM_MISMATCH: '副本摘要与源文件不一致。修复目标节点后可重试原作业。',
  UNAUTHORIZED: '访问令牌无效或已过期', FORBIDDEN: '当前令牌没有此操作的权限', NOT_FOUND: '资源不存在或不在授权范围内',
  REPLICA_QUORUM_UNAVAILABLE: '验证通过的副本数量未达到写入门槛', MISSING_PARTS: '有分片尚未确认',
  MANIFEST_CONFLICT: '提交清单与已确认分片不一致', VERSION_CONDITION_FAILED: '对象版本已经变化，请刷新后重试',
  PART_CONFLICT: '相同片号已有不同内容', UPLOAD_EXPIRED: '上传会话已过期', QUOTA_EXCEEDED: '可预留容量不足',
  OBJECT_VERSION_PRUNED: '版本已超过保留期限', OBJECT_DATA_UNAVAILABLE: '当前没有可校验的副本',
  ARCHIVE_UNAVAILABLE: '该版本的内容已被回收', CONFLICT: '记录已变更或请求冲突，请刷新后核对',
  WRITE_EPOCH_CONFLICT: '当前站点或写入代际发生变化，请核对主站后重新提交',
  SITE_NOT_CONFIGURED: '请在启动环境中初始化站点身份',
  PAIR_OFFER_INVALID: '对端凭据与当前配对信息不符或已过期',
  REPLICATION_SEQUENCE_CONFLICT: '指定序号不是当前可重试的版本',
  REPLICATION_SENDER_UNAVAILABLE: '网关尚未配置对端地址，可使用 replicate 命令重试',
  FAILOVER_STATE_CHANGED: '写端、确认水位或凭据已有变化，请刷新并再次预览',
  FAILOVER_INPUT: '切换请求字段无效',
  RECOVERY_UNAVAILABLE: '所选恢复点未核验、已到期或无法恢复该版本',
  COLD_RESTORE_REQUIRED: '请先恢复这个冷层版本',
  TIER_RATE_REQUIRED: '请先为这个存储桶发布费率',
  TIER_UNAVAILABLE: '此网关的分层存储当前不可用',
};
const state = {
  token: '', bucket: '', buckets: new Map(), view: 'objects', revision: 0,
  objectCursor: '', uploadBefore: 0, auditBefore: 0, selected: new Map(),
  upload: null, transfer: null, detail: null,
  uploadSummary: null, archiveOrigin: null,
  bulkBusy: false, batchBefore: 0, batchDraft: null, batchKey: '', archive: null,
};
const narrowObjects = matchMedia('(max-width: 990px)');
byID('object-grid').append(byID('details'));

function element(name, content, className) {
  const item = document.createElement(name);
  if (content !== undefined) item.textContent = content;
  if (className) item.className = className;
  return item;
}

function message(id, text = '', isError = false) {
  const target = byID(id);
  target.textContent = text;
  target.dataset.level = isError ? 'error' : 'normal';
  target.hidden = !text;
}

function listen(id, event, handler, notice = 'message') {
  byID(id).addEventListener(event, async (input) => {
    try {
      await handler(input);
    } catch (error) {
      message(notice, error.message, true);
    }
  });
}

async function request(path, {method = 'GET', json, body, headers = {}, signal} = {}) {
  const epoch = state.buckets.get(state.bucket)?.write_epoch;
  const response = await fetch(path, {
    method, headers: {...(epoch && method !== 'GET' ? {'X-Write-Epoch': String(epoch)} : {}), ...headers,
      ...(json === undefined ? {} : {'Content-Type': 'application/json'}), Authorization: 'Bearer ' + state.token},
    body: json === undefined ? body : JSON.stringify(json), signal, cache: 'no-store', redirect: 'error',
  });
  if (!response.ok) {
    const failure = await response.json().catch(() => ({}));
    const detail = failure.missing_parts ? '（' + failure.missing_parts.join('、') + '）' : failure.field ? '（' + failure.field + '）' : '';
    const error = new Error((problems[failure.code] || failure.code || 'HTTP ' + response.status) + detail);
    error.status = response.status;
    throw error;
  }
  return response;
}

async function data(path, options) {
  return (await request(path, options)).json();
}

function bucketAPI(resource, params) {
  if (!state.bucket) throw new Error('请先选择一个存储桶');
  return '/v1/buckets/' + encodeURIComponent(state.bucket) + '/' + resource + (params ? '?' + query(params) : '');
}

function size(value) {
  if (value < 1024) return value.toLocaleString('zh-CN') + ' B';
  const place = Math.min(4, Math.floor(Math.log(value) / Math.log(1024)));
  return (value / 1024 ** place).toLocaleString('zh-CN', {maximumFractionDigits: 2}) + ' ' + ['B', 'KiB', 'MiB', 'GiB', 'TiB'][place];
}

function row(target, fields) {
  const tr = element('tr');
  for (const value of fields) {
    const cell = element('td');
    if (value instanceof Node) cell.append(value);
    else cell.textContent = value;
    tr.append(cell);
  }
  target.append(tr);
}

function integrityRows(target, part) {
  const last = labels[part.check_state] || '待巡检';
  const attempt = part.check_attempt ? ` #${part.check_attempt}` : '';
  row(target, [part.part_number, part.healthy_copies + ' / ' + part.target_copies, last + attempt + ' · ' + stamp(part.checked_at)]);
  const mismatch = part.last_digest_mismatch;
  if (!mismatch) return;
  const expected = element('div');
  const expectedValue = element('dd');
  expectedValue.append(element('code', mismatch.expected_sha256));
  expected.append(element('dt', '预期 SHA-256'), expectedValue);
  const observed = element('div');
  observed.append(element('dt', '实际 SHA-256'));
  for (const digest of mismatch.observed_sha256) {
    const value = element('dd');
    value.append(element('code', digest));
    observed.append(value);
  }
  const comparison = element('dl', undefined, 'digest-comparison');
  comparison.append(expected, observed);
  const details = element('td', undefined, 'digest-evidence');
  details.colSpan = 3;
  details.append(element('strong', `分片 ${part.part_number} 的最近摘要差异 · 巡检 #${mismatch.check_attempt}`),
    element('small', stamp(mismatch.checked_at)), comparison);
  const evidence = element('tr');
  evidence.append(details);
  target.append(evidence);
}

function empty(target, columns, text) {
  const tr = element('tr');
  const td = element('td', text, 'empty');
  td.colSpan = columns;
  tr.append(td);
  target.append(tr);
}

function description(target, fields) {
  target.replaceChildren();
  for (const [label, content] of fields) target.append(element('dt', label), element('dd', content));
}

function action(text, handler, className = 'object-key', notice = 'message') {
  const control = element('button', text, className);
  control.type = 'button';
  control.addEventListener('click', async () => {
    try { await handler(); } catch (error) { message(notice, error.message, true); }
  });
  return control;
}

async function chooseView(name) {
  const tierButton = document.querySelector('[data-view="tiers"]');
  tierButton.hidden = !state.buckets.get(state.bucket)?.can_admin;
  if (name === 'tiers' && tierButton.hidden) name = 'objects';
  if (name !== 'objects') byID('details').close();
  state.view = name;
  for (const button of document.querySelectorAll('[data-view]')) {
    if (button.dataset.view === name) button.setAttribute('aria-current', 'page');
    else button.removeAttribute('aria-current');
  }
  for (const panel of document.querySelectorAll('.view')) panel.hidden = panel.id !== name;
  byID('heading').textContent = labels[name];
  byID('parent-label').textContent = name === 'usage' ? '当前租户' : state.bucket || '暂无授权的存储桶';
  message('message');
  showTransferSummary();
  const revision = ++state.revision;
  await loadPage(name, revision, false);
}

async function loadPage(name, revision, append) {
  if (name === 'usage') return loadUsage(revision, append);
  if (name === 'uploads') return loadUploads(revision, append);
  if (name === 'archive') return loadArchive(revision);
  if (name === 'disaster') return loadDisaster(revision);
  if (name === 'tiers') return loadTiers(revision);
  if (name === 'physical') return loadPhysical();
  return loadObjects(revision, append);
}

async function loadArchive(revision) {
  byID('archive-details').hidden = true;
  byID('archive-back').hidden = true;
  state.archive = null;
  const version = byID('archive-version').value;
  if (!state.bucket || !/^[1-9][0-9]*$/.test(version)) return;
  const path = bucketAPI('versions/' + version + '/archive');
  const lock = await data(path).catch(error => {
    if (error.status === 404) return null;
    throw error;
  });
  const releases = lock ? await data(path + '/releases?limit=100') : [];
  if (revision !== state.revision) return;
  const managed = state.buckets.get(state.bucket)?.can_admin === true;
  const origin = state.archiveOrigin;
  byID('archive-back').hidden = origin?.bucket !== state.bucket || String(origin.item.version_id) !== version;
  state.archive = {version, path, lock};
  description(byID('archive-status'), [
    ['版本编号', version], ['保护编号', lock?.lock_id ?? '—'],
    ['保护状态', lock?.frozen_at ? '🔒 已冻结' : lock?.retain_until && new Date(lock.retain_until) > new Date() ? '🔒 保留期内' : '无有效锁定'],
    ['保留至', stamp(lock?.retain_until)], ['冻结于', stamp(lock?.frozen_at)],
    ['冻结依据', lock?.freeze_reason ?? '—'],
    ['解除权限', '申请人之外的存储桶管理员凭据复核'],
  ]);
  byID('archive-protect').hidden = !managed;
  byID('archive-release').hidden = !managed || !lock?.frozen_at;
  byID('archive-reason').disabled = Boolean(lock?.frozen_at);
  const table = byID('archive-receipts');
  table.replaceChildren();
  for (const receipt of releases) {
    let approval = receipt.approved_by ? `凭据 ${receipt.approved_by} · ${stamp(receipt.approved_at)}` : '待复核';
    if (managed && lock.frozen_at && !receipt.approved_by && receipt.lock_revision === lock.revision) {
      approval = action('确认解除', async () => {
        if (state.archive?.path !== path) return;
        try {
          await data(path + '/releases/' + receipt.release_receipt + '/approve', {
            method: 'POST', headers: {'Idempotency-Key': 'archive-confirm-' + receipt.release_receipt},
          });
        } catch (error) {
          if (error.status === 403) throw new Error(`版本 #${version} 仍在冻结。需由另一张存储桶管理员凭据复核此申请。`);
          throw error;
        }
        if (state.archive?.path === path) await chooseView('archive');
      }, 'secondary');
    }
    row(table, [receipt.release_receipt, receipt.requested_by, receipt.reason, approval]);
  }
  if (!releases.length) empty(table, 4, '暂无解除记录');
  byID('archive-details').hidden = false;
}

async function loadObjects(revision, append) {
  const table = byID('object-rows');
  const history = byID('history').checked;
  byID('object-location').textContent = state.bucket + '/' + byID('prefix').value;
  byID('copy-object-location').hidden = !state.bucket;
  if (!append) {
    table.replaceChildren();
    byID('more-objects').hidden = true;
    state.objectCursor = '';
  }
  if (!state.bucket) {
    empty(table, 5, '使用有权访问存储桶的令牌连接');
    return;
  }
  const page = await data(bucketAPI('objects', {prefix: byID('prefix').value, versions: history, cursor: state.objectCursor, limit: 40}));
  if (revision !== state.revision) return;
  const writable = state.buckets.get(state.bucket).can_write;
  byID('delete-batches').hidden = !writable;
  for (const item of page.items) {
    const box = element('input');
    box.type = 'checkbox';
    box.hidden = history || !writable;
    box.checked = state.selected.has(item.object_key);
    box.setAttribute('aria-label', '选择 ' + item.object_key);
    box.addEventListener('change', () => {
      if (box.checked) state.selected.set(item.object_key, item.version_id);
      else state.selected.delete(item.object_key);
      selection();
    });
    const key = action(item.object_key, () => openDetails(item, key));
    const version = item.kind === 'delete_marker' ? item.revision + ' · 删除标记' : item.pruned_at ? item.revision + ' · 已清理' : item.revision;
    row(table, [box, key, version, size(item.bytes), stamp(item.created_at)]);
  }
  if (!table.childElementCount) empty(table, 5, '当前筛选条件下没有对象');
  state.objectCursor = page.next_cursor || '';
  byID('more-objects').hidden = !state.objectCursor;
  selection();
}

function selection() {
  byID('selection').hidden = !state.selected.size;
  byID('selected-count').textContent = '已选 ' + state.selected.size + ' 个对象';
}

function deleteBatchPath(key = '') {
  return bucketAPI('delete-batches' + (key ? '/' + encodeURIComponent(key) : ''));
}

async function loadDeleteBatches(append = false) {
  const bucket = state.bucket;
  const path = deleteBatchPath() + '?' + query({before: (append && state.batchBefore) || undefined});
  const summaries = await data(path);
  if (state.bucket !== bucket) return;
  const select = byID('batch-list');
  const active = Array.from(select.options).find((option) => option.value === state.batchKey);
  if (!append) select.replaceChildren(new Option('选择批次', ''));
  for (const entry of summaries) {
    select.add(new Option('#' + entry.batch_id + ' · ' + stamp(entry.created_at) + ' · ' + entry.handled_items + '/' + entry.total_items, entry.request_key));
  }
  if (!append && active?.value && !summaries.some((entry) => entry.request_key === active.value)) select.add(active);
  select.value = state.batchKey;
  state.batchBefore = summaries.at(-1)?.batch_id || 0;
  byID('batch-more').hidden = summaries.length < 25;
}

function renderDeleteBatch(batch) {
  const list = byID('bulk-results');
  state.batchKey = batch?.request_key || '';
  list.replaceChildren();
  list.hidden = !batch;
  byID('batch-execute').hidden = !batch || batch.state === 'completed';
  if (!batch) {
    message('batch-note');
    return;
  }
  for (const item of batch.items) {
    const outcome = item.state === 'succeeded' ? '删除标记 #' + item.delete_marker_id :
      item.state === 'failed' ? problems[item.reason] || item.reason : '未开始';
    const result = element('li', item.object_key + ' · 原版本 #' + item.expected_version + ' · ' + outcome);
    if (item.state === 'failed') result.dataset.level = 'error';
    list.append(result);
    if (item.state !== 'not_started' && state.selected.get(item.object_key) === item.expected_version) state.selected.delete(item.object_key);
  }
  selection();
  message('batch-note', '批次 #' + batch.batch_id + ' · 操作凭据 #' + batch.credential_id);
}

async function withDeleteBatch(action) {
  if (state.bulkBusy) return;
  state.bulkBusy = true;
  const controls = ['bucket', 'remove-selected', 'batch-execute', 'batch-list', 'batch-refresh', 'batch-more'].map(byID);
  for (const control of controls) control.disabled = true;
  try {
    await action();
  } finally {
    for (const control of controls) control.disabled = false;
    state.bulkBusy = false;
  }
}

function versionState(item) {
  if (item.kind === 'delete_marker') return '删除标记';
  if (item.pruned_at) return '已清理';
  return '数据版本';
}

async function openDetails(item, source = state.detail?.source) {
  const detail = {item, source, bucket: state.bucket, version: item.version_id,
    path: bucketAPI('object', {key: item.object_key, version_id: item.version_id})};
  state.detail = detail;
  const active = item.kind === 'object' && !item.pruned_at;
  byID('detail-heading').textContent = item.object_key;
  description(byID('object-detail'), [
    ['存储桶', detail.bucket], ['版本 ID', item.version_id], ['版本序号', item.revision], ['大小', size(item.bytes)],
    ['创建时间', stamp(item.created_at)], ['版本状态', versionState(item)], ['SHA-256', item.sha256 || '—'],
  ]);
  byID('download-row').hidden = !active;
  byID('version-tier').hidden = true;
  byID('download').hidden = false;
  byID('open-version-archive').hidden = item.kind !== 'object';
  byID('version-history').hidden = true;
  byID('version-history').replaceChildren();
  byID('byte-range').hidden = !active || item.bytes <= 0;
  byID('range-start').max = item.bytes - 1;
  byID('range-start').value = 0;
  byID('range-end').max = item.bytes - 1;
  byID('range-end').value = Math.min(item.bytes, MiB) - 1;
  const canInspectReplicas = active && state.buckets.get(state.bucket).can_admin;
  byID('download-report').hidden = !canInspectReplicas;
  byID('show-replicas').hidden = !canInspectReplicas;
  byID('show-replicas').setAttribute('aria-expanded', 'false');
  byID('replica-details').hidden = true;
  byID('replica-rows').replaceChildren();
  byID('integrity-heading').hidden = !active;
  byID('integrity-table').hidden = !active;
  byID('integrity-rows').replaceChildren();
  message('detail-note');
  const panel = byID('details');
  if (!panel.open) {
    if (narrowObjects.matches) panel.showModal();
    else panel.show();
  }
  byID('detail-heading').focus({preventScroll: true});
  byID('detail-heading').scrollIntoView({block: 'nearest'});
  if (active) {
    loadVersionTier(detail).catch(error => {
      if (state.detail === detail) message('detail-note', error.message, true);
    });
    try {
      const result = await data(bucketAPI('integrity', {key: item.object_key, version_id: item.version_id}));
      if (state.detail !== detail) return;
      for (const part of result.parts) integrityRows(byID('integrity-rows'), part);
    } catch (error) {
      if (state.detail === detail) message('detail-note', error.message, true);
    }
  }
}

async function loadObjectVersions(detail, cursor = '') {
  const page = await data(bucketAPI('objects', {prefix: detail.item.object_key, versions: true, cursor, limit: 30}));
  if (state.detail !== detail || !byID('details').open) return;
  const list = byID('version-history');
  list.querySelector('[data-more-versions]')?.remove();
  if (!cursor) list.replaceChildren();
  const matches = page.items.filter(item => item.object_key === detail.item.object_key);
  for (const item of matches) {
    const row = element('li');
    const version = action(`版本 #${item.version_id} · ${stamp(item.created_at)}`, () => openDetails(item, detail.source), 'object-key', 'detail-note');
    version.setAttribute('aria-current', String(item.version_id === detail.version));
    row.append(version, element('small', versionState(item) + (item.sha256 ? ' · ' + item.sha256 : '')));
    list.append(row);
  }
  if (page.next_cursor && matches.length === page.items.length) {
    const more = element('li');
    more.dataset.moreVersions = '';
    more.append(action('加载更早版本', () => loadObjectVersions(detail, page.next_cursor), 'secondary', 'detail-note'));
    list.append(more);
  }
  if (!list.children.length) list.append(element('li', '此对象没有当前可见的版本。'));
  list.hidden = false;
}

async function download() {
  const detail = state.detail;
  if (!detail) return;
  const filename = detail.item.object_key.split('/').filter(Boolean).at(-1) || 'object.bin';
  if (detail.item.bytes > 64 * MiB) {
    if (!window.showSaveFilePicker) throw new Error('当前浏览器可下载至 64 MiB。更大的文件请用 API 客户端下载。');
    const destination = await window.showSaveFilePicker({suggestedName: filename});
    const response = await request(detail.path);
    await response.body.pipeTo(await destination.createWritable());
  } else {
    const response = await request(detail.path);
    saveDownload(await response.blob(), filename);
  }
  message('detail-note', '已校验并传输所选版本');
}

function saveDownload(blob, filename) {
  const local = URL.createObjectURL(blob);
  const link = element('a');
  link.href = local;
  link.download = filename;
  document.body.append(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(local), 30000);
}

function showTransferSummary() {
  const summary = state.uploadSummary;
  const visible = summary?.bucket === state.bucket;
  byID('transfer-summary').hidden = !visible;
  byID('transfer-open-version').hidden = !visible || !summary.version;
  byID('transfer-summary-text').textContent = visible ? summary.text : '';
}

function uploadProgress(text, version) {
  state.uploadSummary = {text, version, bucket: state.bucket};
  message('upload-status', text);
  showTransferSummary();
}

function remainingBytes(upload) {
  if (upload.state === 'published') return '0 B';
  return upload.planned_bytes === undefined ? '未登记总量' : size(Math.max(0, upload.planned_bytes - upload.uploaded_bytes));
}

async function loadUploads(revision, append) {
  const table = byID('upload-rows');
  if (!append) {
    table.replaceChildren();
    byID('more-uploads').hidden = true;
    state.uploadBefore = 0;
  }
  if (!state.bucket) {
    empty(table, 6, '请选择一个存储桶');
    return;
  }
  const path = bucketAPI('uploads', {limit: 30, before: state.uploadBefore || undefined});
  const page = await data(path);
  if (revision !== state.revision) return;
  for (const upload of page.items) {
    const controls = element('div', undefined, 'buttons');
    controls.append(action('查看', () => showUpload(upload)));
    if (upload.state === 'open' && !upload.expired) {
      controls.append(action('中止', async () => {
        if (!confirm('中止此会话并释放其预留容量？')) return;
        await data('/v1/uploads/' + upload.upload_id, {method: 'DELETE'});
        if (state.upload?.upload_id === upload.upload_id) resetUpload();
        await chooseView('uploads');
      }));
    }
    const status = upload.expired ? '已过期' : labels[upload.state];
    const confirmed = upload.state === 'published'
      ? (upload.planned_bytes === undefined ? '已转入对象版本' : size(upload.planned_bytes))
      : size(upload.uploaded_bytes);
    row(table, [upload.object_key, status, confirmed, remainingBytes(upload), stamp(upload.expires_at), controls]);
  }
  if (!table.childElementCount) empty(table, 6, '暂无上传会话');
  state.uploadBefore = page.next_before || 0;
  byID('more-uploads').hidden = !state.uploadBefore;
}

function showUpload(upload) {
  if (state.transfer) throw new Error('请先暂停当前传输');
  if (upload.bucket_id !== state.buckets.get(state.bucket)?.id) throw new Error('请在该会话所属的存储桶中打开');
  byID('upload-id').value = upload.upload_id;
  byID('upload-info').hidden = false;
  description(byID('upload-info'), [
    ['对象键', upload.object_key], ['状态', upload.expired ? '已过期' : labels[upload.state]],
    ['确认字节', size(upload.uploaded_bytes)], ['剩余', remainingBytes(upload)], ['会话 ID', upload.upload_id],
    ['到期时间', stamp(upload.expires_at)], ['发布版本', upload.completed_version_id || '—'],
  ]);
  if (upload.state === 'open' && !upload.expired) {
    state.upload = upload;
    byID('object-key').value = upload.object_key;
    byID('object-key').readOnly = true;
    byID('upload-heading').textContent = '继续上传';
    byID('clear-upload').hidden = false;
  } else {
    resetUpload(false);
  }
}

function resetUpload(clearInfo = true) {
  state.upload = null;
  byID('object-key').readOnly = false;
  byID('object-key').value = '';
  byID('upload-file').value = '';
  byID('upload-heading').textContent = '开始上传';
  byID('clear-upload').hidden = true;
  if (clearInfo) {
    byID('upload-info').hidden = true;
    byID('upload-id').value = '';
  }
}

async function transfer(file, key) {
  const chunk = Math.max(4 * MiB, Math.ceil(file.size / 10000));
  if (chunk > 128 * MiB) throw new Error('文件超出分片容量上限');
  const control = new AbortController();
  const signal = control.signal;
  state.transfer = control;
  byID('send-upload').disabled = true;
  byID('bucket').disabled = true;
  byID('cancel-transfer').hidden = false;
  byID('progress').hidden = false;
  byID('progress').value = 0;
  uploadProgress(`${key} · 正在读取上传会话`);
  try {
    const upload = state.upload || await data(bucketAPI('uploads'), {method: 'POST', json: {object_key: key, planned_bytes: file.size}, signal});
    if (upload.planned_bytes !== undefined && upload.planned_bytes !== file.size) throw new Error('所选文件大小与会话规划不一致');
    state.transfer = null;
    showUpload(upload);
    state.transfer = control;
    const path = '/v1/uploads/' + upload.upload_id;
    const known = new Map();
    for (let after = 0;;) {
      const page = await data(path + '/parts?' + query({after, limit: 1000}), {signal});
      for (const part of page) known.set(part.part_number, part);
      if (page.length < 1000) break;
      after = page.at(-1).part_number;
    }
    const parts = [];
    const count = Math.max(1, Math.ceil(file.size / chunk));
    let confirmedBytes = Array.from(known.values()).reduce((total, part) => total + part.bytes, 0);
    byID('progress').value = 100 * known.size / count;
    uploadProgress(`${key} · 已确认 ${known.size} / ${count} 片 · 剩余 ${size(Math.max(0, file.size - confirmedBytes))}`);
    for (let index = 0; index < count; index++) {
      signal.throwIfAborted();
      const part = file.slice(index * chunk, (index + 1) * chunk);
      const hash = await crypto.subtle.digest('SHA-256', await part.arrayBuffer());
      const sha256 = [...new Uint8Array(hash)].map((byte) => byte.toString(16).padStart(2, '0')).join('');
      const partNumber = index + 1;
      const prior = known.get(partNumber);
      if (prior && prior.sha256 !== sha256) {
        throw new Error('第 ' + partNumber + ' 片与会话记录不一致，请选择原文件或新开会话');
      }
      if (!prior) {
        await data(path + '/parts/' + partNumber, {method: 'PUT', body: part, headers: {'X-Checksum-SHA256': sha256}, signal});
        known.set(partNumber, {sha256, bytes: part.size});
        confirmedBytes += part.size;
      }
      parts.push({part_number: partNumber, sha256});
      byID('progress').value = 100 * known.size / count;
      uploadProgress(`${key} · 已确认 ${known.size} / ${count} 片 · 剩余 ${size(Math.max(0, file.size - confirmedBytes))}`);
    }
    uploadProgress(`${key} · 正在核对副本并发布版本`);
    const version = await data(path + '/complete', {method: 'POST', json: {parts}, signal});
    uploadProgress(`${key} · 已发布版本 #${version.version_id} · SHA-256 ${version.sha256}`, version);
    resetUpload();
    if (state.view === 'uploads') await chooseView('uploads');
  } catch (error) {
    const session = state.upload?.upload_id;
    const reason = signal.aborted ? '传输已暂停' : error.message;
    uploadProgress(session ? `${key} · ${reason} · 会话 ${session} 可重新核对分片后续传` : `${key} · ${reason}`);
    if (!signal.aborted) message('upload-status', byID('transfer-summary-text').textContent, true);
  } finally {
    state.transfer = null;
    byID('send-upload').disabled = false;
    byID('bucket').disabled = false;
    byID('cancel-transfer').hidden = true;
  }
}

async function loadUsage(revision, append) {
  const table = byID('audit-rows');
  if (!append) {
    table.replaceChildren();
    byID('usage-metrics').replaceChildren();
    byID('more-audit').hidden = true;
    byID('quota-form').hidden = true;
    state.auditBefore = 0;
    const usage = await data('/v1/usage');
    if (revision !== state.revision) return;
    byID('quota-form').hidden = false;
    byID('quota-bytes').value = usage.quota_bytes;
    const counters = [
      ['租户容量', usage.quota_bytes], ['当前对象', usage.live_bytes], ['保留历史', usage.retained_history_bytes],
      ['上传预留', usage.reserved_bytes], ['已确认临时数据', usage.confirmed_temporary_bytes], ['暂存片大小', usage.staging_temporary_bytes],
      ['去重后的当前数据', usage.distinct_live_block_bytes], ['已校验副本', usage.physical_healthy_bytes], ['待确认副本', usage.physical_unverified_bytes],
    ];
    for (const [name, bytes] of counters) {
      const item = element('div', undefined, 'metric');
      item.append(element('span', name), element('strong', size(bytes)));
      byID('usage-metrics').append(item);
    }
  }
  const events = await data('/v1/audit?' + query({limit: 25, before: state.auditBefore || undefined}));
  if (revision !== state.revision) return;
  for (const event of events) {
    const target = event.details?.object_key || event.details?.upload_id || '#' + event.target_id;
    row(table, [stamp(event.occurred_at), labels[event.type] || event.type, target, event.credential_id ? '#' + event.credential_id : '服务']);
  }
  if (!table.childElementCount) empty(table, 4, '暂无审计记录');
  state.auditBefore = events.at(-1)?.id || 0;
  byID('more-audit').hidden = events.length < 25;
}

async function refreshBuckets() {
  const current = new Map();
  for (let after = '';;) {
    const page = await data('/v1/buckets?' + query({after, limit: 1000}));
    for (const bucket of page) current.set(bucket.name, bucket);
    if (page.length < 1000) break;
    after = page.at(-1).name;
  }
  state.buckets = current;
}

listen('login', 'submit', async (event) => {
  event.preventDefault();
  const button = event.submitter;
  button.disabled = true;
  message('connect-message');
  state.token = byID('token').value.trim();
  state.buckets.clear();
  try {
    await refreshBuckets();
  } catch (error) {
    state.token = '';
    throw error;
  } finally {
    button.disabled = false;
  }
  byID('token').value = '';
  const select = byID('bucket');
  select.replaceChildren();
  for (const name of state.buckets.keys()) select.append(new Option(name, name));
  state.bucket = select.value;
  byID('connect').hidden = true;
  byID('logout').hidden = false;
  byID('app').hidden = false;
  await chooseView('objects');
  await openExerciseVersionFromURL();
}, 'connect-message');

listen('logout', 'click', () => {
  state.transfer?.abort();
  location.reload();
});
listen('bucket', 'change', () => {
  state.bucket = byID('bucket').value;
  byID('details').close();
  state.archiveOrigin = null;
  byID('archive-lookup').reset();
  byID('archive-protect').reset();
  byID('archive-release').reset();
  resetDisaster();
  state.selected.clear();
  resetDeleteBatches();
  resetUpload();
  return chooseView(state.view);
});
for (const button of document.querySelectorAll('[data-view]')) {
  button.addEventListener('click', () => chooseView(button.dataset.view).catch((error) => message('message', error.message, true)));
}
listen('refresh', 'click', async () => {
  await refreshBuckets();
  await chooseView(state.view);
});
listen('archive-lookup', 'submit', (event) => {
  event.preventDefault();
  return chooseView('archive');
});
listen('archive-back', 'click', async () => {
  const origin = state.archiveOrigin;
  if (origin?.bucket !== state.bucket) return;
  await chooseView('objects');
  if (state.view === 'objects' && state.bucket === origin.bucket) await openDetails(origin.item);
});
listen('archive-protect', 'submit', async (event) => {
  event.preventDefault();
  const current = state.archive;
  if (!current) return;
  const retain = byID('archive-until').value;
  const reason = byID('archive-reason').disabled ? '' : byID('archive-reason').value.trim();
  if (!retain && !reason) throw new Error('请填写保留时间或冻结原因');
  await data(current.path, {
    method: 'PUT',
    json: {expected_revision: current.lock?.revision ?? 0, retain_until: retain ? new Date(retain).toISOString() : undefined, freeze_reason: reason},
  });
  if (state.archive !== current) return;
  event.target.reset();
  await chooseView('archive');
});
listen('archive-release', 'submit', async (event) => {
  event.preventDefault();
  const current = state.archive;
  if (!current?.lock) return;
  await data(current.path + '/releases', {
    method: 'POST',
    headers: {'Idempotency-Key': `archive-release-${current.lock.lock_id}-${current.lock.revision}`},
    json: {expected_revision: current.lock.revision, reason: byID('archive-release-reason').value},
  });
  if (state.archive !== current) return;
  event.target.reset();
  await chooseView('archive');
});
listen('bucket-form', 'submit', async (event) => {
  event.preventDefault();
  if (state.transfer || state.bulkBusy) throw new Error('请等当前操作结束');
  const button = event.submitter;
  const name = byID('bucket-name').value;
  const replica_count = byID('copies').valueAsNumber;
  const write_quorum = byID('quorum').valueAsNumber;
  if (write_quorum > replica_count) throw new Error('写入门槛不能高于副本数');
  button.disabled = true;
  try {
    const bucket = await data('/v1/buckets', {method: 'POST', json: {name, policy: {replica_count, write_quorum, upload_ttl_seconds: 86400}}});
    state.buckets.set(bucket.name, bucket);
    byID('bucket').append(new Option(bucket.name, bucket.name));
    if (!state.transfer && !state.bulkBusy) {
      byID('bucket').value = bucket.name;
      state.bucket = bucket.name;
      state.selected.clear();
      resetDeleteBatches();
      resetUpload();
      await chooseView('objects');
    }
    byID('bucket-name').value = '';
  } finally {
    button.disabled = false;
  }
});
listen('quota-form', 'submit', async (event) => {
  event.preventDefault();
  const quota_bytes = byID('quota-bytes').valueAsNumber;
  if (!Number.isSafeInteger(quota_bytes) || quota_bytes < 1) throw new Error('请填写有效的整数字节数');
  event.submitter.disabled = true;
  try {
    await data('/v1/usage/quota', {method: 'PUT', json: {quota_bytes}});
    if (state.view === 'usage') await chooseView('usage');
  } finally {
    event.submitter.disabled = false;
  }
});
listen('object-filter', 'submit', (event) => {
  event.preventDefault();
  return chooseView('objects');
});
listen('copy-object-location', 'click', async () => {
  await navigator.clipboard.writeText(byID('object-location').textContent);
  message('message', '已复制存储桶与前缀');
});
for (const [id, view] of [['more-objects', 'objects'], ['more-uploads', 'uploads'], ['more-audit', 'usage']]) {
  listen(id, 'click', async () => {
    byID(id).disabled = true;
    try { await loadPage(view, state.revision, true); } finally { byID(id).disabled = false; }
  });
}
function resetDeleteBatches() {
  const section = byID('delete-batches');
  section.open = false;
  section.hidden = true;
  byID('batch-list').replaceChildren();
  byID('batch-more').hidden = true;
  state.batchBefore = 0;
  renderDeleteBatch(null);
  message('batch-note');
}

listen('delete-batches', 'toggle', () => {
  if (byID('delete-batches').open && !state.bulkBusy && !byID('batch-list').options.length) return withDeleteBatch(() => loadDeleteBatches());
}, 'batch-note');
listen('batch-list', 'change', (event) => withDeleteBatch(async () => {
  const key = event.target.value;
  renderDeleteBatch(key ? await data(deleteBatchPath(key)) : null);
}), 'batch-note');
listen('batch-refresh', 'click', () => withDeleteBatch(async () => {
  await loadDeleteBatches();
  if (state.batchKey) renderDeleteBatch(await data(deleteBatchPath(state.batchKey)));
}), 'batch-note');
listen('batch-more', 'click', () => withDeleteBatch(() => loadDeleteBatches(true)), 'batch-note');
listen('remove-selected', 'click', () => withDeleteBatch(async () => {
  const items = Array.from(state.selected, ([object_key, expected_version]) => ({object_key, expected_version}));
  if (items.length > 50) throw new Error('每批最多 50 个对象，请缩小选集');
  if (items.some((item) => !Number.isSafeInteger(item.expected_version))) throw new Error('请通过 API 指定完整版本号');
  const previous = state.batchDraft;
  const payload = JSON.stringify(items);
  const key = previous?.bucket === state.bucket && previous.payload === payload ? previous.key :
    'batch-' + Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) => byte.toString(16).padStart(2, '0')).join('');
  state.batchDraft = {bucket: state.bucket, key, payload};
  byID('delete-batches').open = true;
  let batch;
  try {
    batch = await data(deleteBatchPath(key), {method: 'PUT', json: {items}});
  } catch (error) {
    if (error.status) throw error;
    batch = await data(deleteBatchPath(key));
  }
  state.batchDraft = null;
  renderDeleteBatch(batch);
  state.selected.clear();
  selection();
  await loadDeleteBatches();
  if (state.view === 'objects') await chooseView('objects');
}), 'batch-note');
listen('batch-execute', 'click', () => withDeleteBatch(async () => {
  if (!state.batchKey || !confirm('为仍未处理的对象添加删除标记？')) return;
  const path = deleteBatchPath(state.batchKey);
  try {
    renderDeleteBatch(await data(path + '/execute', {method: 'POST'}));
  } catch (error) {
    if (error.status && error.status < 500) throw error;
    renderDeleteBatch(await data(path));
  }
  await loadDeleteBatches();
  if (state.view === 'objects') await chooseView('objects');
}), 'batch-note');
listen('download', 'click', download, 'detail-note');
listen('copy-object-key', 'click', async () => {
  if (!state.detail) return;
  await navigator.clipboard.writeText(state.detail.item.object_key);
  message('detail-note', '已复制完整对象键');
}, 'detail-note');
listen('copy-version-path', 'click', async () => {
  const detail = state.detail;
  if (!detail) return;
  await navigator.clipboard.writeText(`${detail.bucket}/${detail.item.object_key}`);
  if (state.detail === detail) message('detail-note', '已复制存储桶和对象路径');
}, 'detail-note');
listen('open-version-history', 'click', () => loadObjectVersions(state.detail), 'detail-note');
listen('open-version-archive', 'click', async () => {
  if (!state.detail) return;
  state.archiveOrigin = state.detail;
  byID('archive-version').value = state.detail.version;
  await chooseView('archive');
  if (state.view === 'archive') byID('archive-back').focus();
});
listen('byte-range', 'submit', async (event) => {
  event.preventDefault();
  const detail = state.detail;
  if (!detail) return;
  const start = byID('range-start').valueAsNumber;
  const end = byID('range-end').valueAsNumber;
  if (end < start || end - start + 1 > 64 * MiB) throw new Error('请选择有效起止字节，单次最多读取 64 MiB。');
  const response = await request(detail.path, {headers: {Range: `bytes=${start}-${end}`}});
  if (response.status !== 206 || response.headers.get('Content-Range') !== `bytes ${start}-${end}/${detail.item.bytes}`) {
    throw new Error('服务端未返回所请求的字节范围。');
  }
  const bytes = await response.blob();
  if (state.detail !== detail) return;
  saveDownload(bytes, `version-${detail.version}-bytes-${start}-${end}.bin`);
  message('detail-note', `所选版本 #${detail.version} 已返回字节 ${start}–${end}`);
}, 'detail-note');
listen('details', 'close', () => {
  if (byID('details').open) return;
  const source = state.detail?.source;
  state.detail = null;
  if (state.view === 'objects' && source?.isConnected) source.focus();
});
narrowObjects.addEventListener('change', () => {
  const dialog = byID('details');
  if (!dialog.open) return;
  dialog.close();
  if (narrowObjects.matches) dialog.showModal();
  else dialog.show();
  byID('detail-heading').focus({preventScroll: true});
});
listen('transfer-open-version', 'click', async () => {
  const summary = state.uploadSummary;
  if (summary?.bucket !== state.bucket || !summary.version) return;
  await chooseView('objects');
  if (state.view === 'objects' && state.bucket === summary.bucket) await openDetails(summary.version);
});
listen('show-replicas', 'click', async () => {
  const detail = state.detail;
  if (!detail || detail.loadingReplicas) return;
  const toggle = byID('show-replicas');
  const section = byID('replica-details');
  if (!section.hidden) {
    section.hidden = true;
    toggle.setAttribute('aria-expanded', 'false');
    return;
  }
  detail.loadingReplicas = true;
  let report;
  try {
    report = await data(bucketAPI('object-report.json', {key: detail.item.object_key, version_id: detail.version}));
  } catch (error) {
    if (state.detail === detail) throw error;
    return;
  } finally {
    detail.loadingReplicas = false;
  }
  if (state.detail !== detail || !byID('details').open) return;
  const rows = byID('replica-rows');
  rows.replaceChildren();
  for (const part of report.parts) {
    for (const replica of part.replicas) {
      row(rows, [part.part_number, replica.node, nodeLabels[replica.node_state] || replica.node_state,
        replicaLabels[replica.replica_state] || replica.replica_state, stamp(replica.checked_at)]);
    }
    if (!part.replicas.length) row(rows, [part.part_number, '暂无登记副本', '—', '—', '—']);
  }
  if (!rows.childElementCount) empty(rows, 5, '此版本没有数据分片');
  section.hidden = false;
  toggle.setAttribute('aria-expanded', 'true');
  byID('replica-heading').focus();
}, 'detail-note');
listen('download-report', 'click', async () => {
  const detail = state.detail;
  if (!detail) return;
  const response = await request(bucketAPI('object-report.json', {key: detail.item.object_key, version_id: detail.version}));
  saveDownload(await response.blob(), 'object-report.json');
  message('detail-note', '已导出所选版本的副本与用量报告');
}, 'detail-note');
listen('upload-form', 'submit', (event) => {
  event.preventDefault();
  if (state.bulkBusy) throw new Error('请等批量操作结束');
  const file = byID('upload-file').files[0];
  return transfer(file, byID('object-key').value || file.name);
}, 'upload-status');
listen('resume-form', 'submit', async (event) => {
  event.preventDefault();
  showUpload(await data('/v1/uploads/' + encodeURIComponent(byID('upload-id').value)));
}, 'upload-status');
listen('cancel-transfer', 'click', () => state.transfer?.abort());
listen('clear-upload', 'click', () => {
  if (!state.transfer) resetUpload();
});
