'use strict';

const physicalLabels = {
  retention: '保留期内', legal_hold: '已冻结', pruned: '历史数据已清理',
  authority: '权威副本', backup: '灾备副本', migration: '迁移临时副本',
  pending: '待恢复', restored: '已恢复', skipped: '目标已存在，已跳过',
};
const physicalKeys = new Map();

function loadPhysical() {
  const scope = state.buckets.get(state.bucket);
  byID('physical-admin').hidden = !scope?.can_admin;
  byID('prefix-approve').hidden = !scope?.can_admin;
  for (const id of ['prefix-apply','prefix-run']) byID(id).hidden = !scope?.can_write;
  for (const id of ['physical-move-job','prefix-job']) byID(id).reset();
  physicalTable('请选择前缀进行预览，或输入业务编号查询进度。', [], []);
}

function physicalTable(summary, headings, records) {
  byID('physical-summary').textContent = summary;
  const head = byID('physical-head'), body = byID('physical-rows');
  head.replaceChildren();
  body.replaceChildren();
  for (const label of headings) {
    const cell = document.createElement('th');
    cell.textContent = label;
    head.append(cell);
  }
  for (const values of records) row(body, values);
  if (headings.length && !records.length) empty(body, headings.length, '所选范围没有记录');
}

function showMigration(job) {
  const plan = job.plan || job;
  const verified = new Set(job.verified_version_ids || []);
  if (job.id) byID('physical-move-job').elements.id.value = job.id;
  const summary = (job.id ? '迁移作业 #' + job.id + '。' : '') +
    '候选 ' + size(plan.candidate_bytes) + '，新增副本需 ' + size(plan.additional_copy_bytes) +
    '，可用 ' + size(plan.allocatable_bytes) + '。' + (plan.blocked ? '目标余量或独立故障域不足。' : '');
  physicalTable(summary, ['源版本','键','字节','处理结果'], plan.versions.map(item =>
    [item.version_id,item.key,item.bytes,physicalLabels[item.excluded] || (verified.has(item.version_id) ? '已校验并切换' : '可迁移')]));
}

function showRecovery(job) {
  if (job.id) byID('prefix-job').elements.id.value = job.id;
  physicalTable((job.id ? '恢复申请 #' + job.id + (job.approved ? ' 已批准。' : ' 待批准。') : '') +
    job.bucket + ' · ' + job.items.length + ' 个版本，共 ' + size(job.total_bytes),
    ['源版本','源键','目标键','目标版本','状态','SHA-256'],job.items.map(item =>
      [item.source_version,item.source_key,item.target_key,item.target_version || '—',
       item.status === 'pending' && item.collision_at_preview ? '目标重名' : physicalLabels[item.status],item.verified_sha256 || '—']));
}

function planAction(form, resource, display, makeSpec) {
  listen(form,'submit',async event => {
    event.preventDefault();
    const revision = state.revision;
    const spec = makeSpec(event.currentTarget);
    const start = event.submitter?.value === 'start';
    const fingerprint = JSON.stringify([state.bucket,resource,spec]);
    if (start) {
      if (!physicalKeys.has(fingerprint)) physicalKeys.set(fingerprint,'ui-' + crypto.randomUUID());
      spec.request_key = physicalKeys.get(fingerprint);
    }
    const result = await data(bucketAPI(resource + (start ? '' : '/preview')), {method:'POST',json:spec});
    if (revision === state.revision) display(result);
    if (start) physicalKeys.delete(fingerprint);
  });
}

planAction('physical-move','physical-migrations',showMigration,form => ({
  pool:form.elements.pool.value, prefix:form.elements.prefix.value,
  include_history:form.elements.history.checked,version_id:Number(form.elements.version_id.value),
}));
planAction('prefix-plan','prefix-recoveries',showRecovery,form => ({
  ...Object.fromEntries(new FormData(form)),version_id:Number(form.elements.version_id.value),
}));

for (const [id,resource,display] of [['physical-move-job','physical-migrations',showMigration],['prefix-job','prefix-recoveries',showRecovery]]) {
  listen(id,'submit',async event => {
    event.preventDefault();
    const revision = state.revision;
    const action = event.submitter?.value || 'lookup';
    const path = resource + '/' + event.currentTarget.elements.id.value;
    const result = await data(bucketAPI(path + (action === 'lookup' ? '' : '/' + action)), {method:action === 'lookup' ? 'GET' : 'POST'});
    if (revision === state.revision) display(result);
  });
}

listen('physical-bill','submit',async event => {
  event.preventDefault();
  const revision = state.revision;
  const bill = await data(bucketAPI('physical-usage',{prefix:event.currentTarget.elements.prefix.value}));
  if (revision !== state.revision) return;
  physicalTable('客户逻辑用量 ' + size(bill.customer_logical_bytes) + '，已核验物理用量 ' + size(bill.verified_physical_bytes) +
    '，其中灾备 ' + size(bill.backup_bytes) + '、迁移临时用量 ' + size(bill.migration_bytes) +
    (bill.complete ? '。' : '。部分节点未通过校验。'), ['版本','块','节点','站点 / 故障域','池','用途','已核验字节'],
    bill.locations.map(r => [r.version_ids.join('、'),r.block_id,r.node,(r.site || '—') + ' / ' + r.failure_domain,r.pool || '默认热池',
      physicalLabels[r.attribution],r.verified ? r.verified_bytes : '尚未核验']));
});
