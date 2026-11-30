'use strict';

const tierLabels = {
  hot: '热层', cold: '冷层', restore: '临时恢复', migration: '层级迁移',
  pending: '待执行', verifying: '校验中', retry: '待重试', blocked: '已阻断',
  complete: '已完成', expired: '已到期', eligible: '可迁移',
  source_layer: '来源层级不符', prefix: '键前缀不符', tag: '标签不符',
  too_recent: '版本未达年龄', target_protection_unverified: '无法验证等效归档保护',
  replica_lag: '备站确认水位不足', write_epoch_changed: '主站或写入代际变化',
  policy_changed: '策略已换版', source_changed: '来源层级已变化',
  version_unavailable: '版本已不可用', copy_or_verification_failed: '复制或摘要校验失败',
  source_unavailable: '无法读取原始版本',
};
let tierBefore = 0;

function tierFormValues(form, numbers) {
  const values = Object.fromEntries(new FormData(form));
  for (const key of numbers) values[key] = Number(values[key]);
  return values;
}

function tierPolicySpec() {
  const spec = tierFormValues(byID('tier-policy-form'), ['minimum_age_days', 'interval_seconds']);
  spec.target = spec.source === 'hot' ? 'cold' : 'hot';
  return spec;
}

function clearTierPreview() {
  byID('tier-publish').disabled = true;
  byID('tier-preview-summary').textContent = '';
  byID('tier-preview-table').hidden = true;
}

async function loadTiers(revision) {
  clearTierPreview();
  const today = new Date();
  const lastWeek = new Date(today.getTime() - 7 * 86400000);
  byID('tier-cost-form').elements.from.value ||= lastWeek.toISOString().slice(0, 10);
  byID('tier-cost-form').elements.to.value ||= today.toISOString().slice(0, 10);
  byID('tier-cost-summary').textContent = '';
  byID('tier-cost-rows').replaceChildren();
  await Promise.all([loadTierRates(revision), loadTierJobs(revision, false)]);
}

async function loadTierRates(revision) {
  try {
    const rates = await data(bucketAPI('tier-rates'));
    if (revision !== state.revision) return;
    byID('tier-current-rates').textContent = '版本 #' + rates.rate_id + ' · ' + rates.currency + ' · 生效 ' + stamp(rates.effective_at);
    for (const input of byID('tier-rate-form').elements) if (input.name) input.value = rates[input.name];
  } catch (error) {
    if (revision !== state.revision) return;
    if (error.status !== 409) throw error;
    byID('tier-current-rates').textContent = error.message;
  }
}

async function loadTierJobs(revision, append) {
  const params = {before: append ? tierBefore : undefined, limit: 50};
  const jobs = await data(bucketAPI('tier-jobs', params));
  if (revision !== state.revision) return;
  const table = byID('tier-jobs');
  if (!append) table.replaceChildren();
  for (const job of jobs) {
    row(table, [
      tierLabels[job.kind] + ' #' + job.job_id, '#' + job.version_id,
      tierLabels[job.source_layer] + ' → ' + tierLabels[job.target_layer],
      tierLabels[job.status], job.attempts,
      tierLabels[job.reason] || (job.available_until ? '可读至 ' + stamp(job.available_until) : stamp(job.next_at)),
    ]);
  }
  if (!table.children.length) empty(table, 6, '当前没有迁移或恢复作业');
  tierBefore = jobs.at(-1)?.job_id;
  byID('tier-more-jobs').hidden = jobs.length < params.limit;
}

function showTierPreview(preview) {
  const reasons = Object.entries(preview.excluded_counts).map(([reason, count]) => tierLabels[reason] + ' ' + count);
  const published = preview.policy_id ? '策略 #' + preview.policy_id + ' 已发布。' : '';
  byID('tier-preview-summary').textContent = published + '预计迁移 ' + preview.eligible_count + ' 个版本、' + size(preview.eligible_bytes) +
    '。按 ' + preview.rate.currency + ' 费率 #' + preview.rate.rate_id + '，日存储费 ' + preview.source_per_day + ' → ' + preview.target_per_day +
    '，一次性迁移 ' + preview.migration_cost + '。' + (reasons.length ? '排除 ' + reasons.join('、') + '。' : '') +
    (preview.sample.length === 100 ? '表中最多显示前 100 项。' : '');
  const target = byID('tier-preview-rows');
  target.replaceChildren();
  for (const item of preview.sample) row(target, ['#' + item.version_id, item.object_key, size(item.bytes), tierLabels[item.reason]]);
  byID('tier-preview-table').hidden = !preview.sample.length;
}

async function loadVersionTier(detail) {
  const tier = await data(bucketAPI('versions/' + detail.version + '/tier'));
  showVersionTier(detail, tier);
}

function showVersionTier(detail, tier) {
  if (state.detail !== detail || !byID('details').open) return;
  const cold = tier.layer === 'cold';
  const status = tier.restore?.status;
  const available = !cold || status === 'complete';
  const timing = status === 'complete' ? ' · 可读至 ' + stamp(tier.restore.available_until)
    : status === 'retry' ? ' · 下次尝试 ' + stamp(tier.restore.next_at)
    : status === 'pending' ? ' · 已排队，开始时间取决于作业积压'
    : status === 'verifying' ? ' · 预计在校验与复制完成后可读' : '';
  byID('version-tier-state').textContent = tierLabels[tier.layer] + (cold ? ' · ' + (tierLabels[status] || '需恢复') + timing : '');
  byID('download').hidden = !available;
  byID('byte-range').hidden = !available || detail.item.bytes <= 0;
  byID('tier-refresh-version').hidden = !cold;
  byID('tier-restore-form').hidden = !cold || ['pending', 'verifying', 'retry', 'complete'].includes(status);
  byID('tier-tag-detail').hidden = !state.buckets.get(detail.bucket)?.can_write;
  byID('tier-tag-form').elements.tags.value = '';
  byID('version-tier').hidden = false;
}

listen('tier-policy-form', 'input', clearTierPreview);
listen('tier-policy-form', 'submit', async event => {
  event.preventDefault();
  clearTierPreview();
  const revision = state.revision, spec = tierPolicySpec();
  const preview = await data(bucketAPI('tier-policy/preview'), {method: 'POST', json: spec});
  if (revision !== state.revision || JSON.stringify(spec) !== JSON.stringify(tierPolicySpec())) return;
  showTierPreview(preview);
  byID('tier-publish').disabled = false;
});
listen('tier-publish', 'click', async () => {
  const revision = state.revision;
  byID('tier-publish').disabled = true;
  const preview = await data(bucketAPI('tier-policy'), {method: 'POST', json: tierPolicySpec()});
  if (revision !== state.revision) return;
  showTierPreview(preview);
  await loadTierJobs(revision, false);
});
listen('tier-rate-form', 'submit', async event => {
  event.preventDefault();
  const revision = state.revision;
  const body = tierFormValues(event.currentTarget, ['hot_per_gib_day', 'cold_per_gib_day', 'restore_per_gib_day', 'migration_per_gib']);
  await data(bucketAPI('tier-rates'), {method: 'POST', json: body});
  if (revision !== state.revision) return;
  clearTierPreview();
  await loadTierRates(revision);
});
listen('tier-more-jobs', 'click', () => loadTierJobs(state.revision, true));
listen('tier-cost-form', 'submit', async event => {
  event.preventDefault();
  const revision = state.revision;
  const {from, to, currency} = tierFormValues(event.currentTarget, []);
  const end = new Date(Date.parse(to) + 86400000);
  const report = await data(bucketAPI('tier-costs', {from: new Date(from).toISOString(), to: end.toISOString(), currency}));
  if (revision !== state.revision) return;
  const amounts = Object.entries(report.totals).map(([code, amount]) => code + ' ' + amount);
  byID('tier-cost-summary').textContent = report.site + ' · ' + report.bucket + ' · ' + (amounts.join('，') || '所选区间没有已计费用量');
  const table = byID('tier-cost-rows');
  table.replaceChildren();
  for (const entry of report.rows) {
    row(table, [tierLabels[entry.metric], entry.quantity + ' ' + entry.unit, '#' + entry.rate_id + ' · ' + stamp(entry.effective_at),
      entry.rate, entry.currency + ' ' + entry.amount]);
  }
});
listen('tier-refresh-version', 'click', () => loadVersionTier(state.detail), 'detail-note');
listen('tier-restore-form', 'submit', async event => {
  event.preventDefault();
  const detail = state.detail;
  const window_seconds = Number(event.currentTarget.elements.minutes.value) * 60;
  const result = await data(bucketAPI('versions/' + detail.version + '/tier/restore'), {method: 'POST', json: {window_seconds}});
  showVersionTier(detail, result);
}, 'detail-note');
listen('tier-tag-form', 'submit', async event => {
  event.preventDefault();
  const detail = state.detail;
  let tags;
  try { tags = JSON.parse(event.currentTarget.elements.tags.value); }
  catch { throw new Error('标签必须是 JSON 对象，例如 {"archive":"yes"}'); }
  await request(bucketAPI('versions/' + detail.version + '/tags'), {method: 'PUT', json: tags});
  if (state.detail === detail) message('detail-note', '已保存版本标签');
}, 'detail-note');
