'use strict';

const dr = {site: null, rule: null, peerOrigin: '', page: null, pointID: '', after: 0, preview: null, retries: new Map(),
  queueAfter: 0, queueRequest: 0, queueEntry: null, nextSequence: null};
const drRole = {primary: '主站', standby: '备站', isolated: '已隔离'};
const drState = {waiting: '待配对', copying: '追赶中', caught_up: '已追平', lagging: '复制滞后', standby: '备站可读', isolated: '已隔离'};
const drCheck = {verified: '已核验', incomplete: '无法完整恢复', pending: '待核验', delete_marker: '删除标记',
  pruned: '内容已回收', damaged: '校验失败'};
const drEvent = {fence: '隔离写端', promote: '提升主站', rejoin: '备站重新接入'};
const drQueueState = {pending: '待发送', receiving: '接收中', validated: '已核验，等待顺序提交'};

function siteLabel(site) {
  return site ? `${site.site_id} · ${site.tenant}/${site.bucket}` : '—';
}

function pairingIdentity(site) {
  const bucket = site.tenant && site.bucket ? `${site.tenant}/${site.bucket}` : site.bucket;
  return [site.site_id, site.region, bucket].filter(Boolean).join(' · ') || '待填写';
}

function pairingContext(target, local, peer, role, revision) {
  const peerRole = role === 'primary' ? 'standby' : 'primary';
  const primary = role === 'primary' ? local : peer;
  const standby = role === 'primary' ? peer : local;
  const fields = [
    ['本站 · ' + drRole[role], pairingIdentity(local)],
    ['对端 · ' + drRole[peerRole], pairingIdentity(peer)],
    ['复制方向', primary.site_id && standby.site_id ? `${primary.site_id} → ${standby.site_id}` : '主站 → 备站'],
  ];
  if (revision !== undefined) fields.push(['已签发规则修订', revision]);
  description(byID(target), fields);
}

function offerPeer() {
  return {
    site_id: byID('dr-peer-site').value.trim(), region: byID('dr-peer-region').value.trim(),
    tenant: byID('dr-peer-tenant').value.trim(), bucket: byID('dr-peer-bucket').value.trim(),
    public_key: byID('dr-peer-key').value.trim(),
  };
}

function updateOfferContext() {
  if (!dr.site) return;
  pairingContext('dr-offer-context', {...dr.site, bucket: state.bucket}, offerPeer(), byID('dr-role').value);
}

function gapLabel(gap) {
  return gap?.length ? gap.join('–') : '无';
}

function discardPreview() {
  dr.preview = null;
  byID('dr-promote').hidden = true;
  byID('dr-preview-result').hidden = true;
  byID('dr-gap-check').checked = false;
}

function resetDisaster() {
  Object.assign(dr, {site: null, rule: null, peerOrigin: '', page: null, pointID: '', after: 0, preview: null});
  dr.retries.clear();
  for (const id of ['dr-offer', 'dr-confirm', 'dr-create-point', 'dr-prefix-form', 'dr-compare', 'dr-fence', 'dr-preview', 'dr-rejoin']) byID(id).reset();
  byID('dr-ticket').value = '';
  byID('dr-ticket-panel').hidden = true;
  discardPreview();
  byID('dr-queue').hidden = true;
  byID('dr-queue-detail').hidden = true;
}

async function optionalDR(path) {
  try { return await data(path); }
  catch (error) {
    if (error.status === 404 || error.status === 409) return null;
    throw error;
  }
}

async function loadDisaster(revision) {
  if (!state.bucket) return;
  const [site, progress] = await Promise.all([optionalDR('/v1/site'), optionalDR(bucketAPI('replication/progress'))]);
  if (revision !== state.revision) return;
  const rule = progress?.rule;
  dr.site = site;
  dr.rule = rule;
  dr.peerOrigin = progress?.peer_origin || '';
  const admin = state.buckets.get(state.bucket)?.can_admin;
  const ready = Boolean(rule?.paired_at);
  dr.nextSequence = progress?.next_seq;
  dr.queueEntry = null;
  dr.queueAfter = 0;
  dr.queueRequest++;
  byID('dr-queue').hidden = !ready || rule.role === 'isolated';
  byID('dr-queue-detail').hidden = true;
  byID('dr-queue-rows').replaceChildren();
  byID('dr-queue-more').hidden = true;
  description(byID('dr-status'), [
    ['本站', site ? site.site_id + ' · ' + site.region : '尚未初始化'],
    ['签名公钥', site?.public_key || '—'], ['复制状态', drState[progress?.state] || '待配对'],
    ['本站角色', drRole[rule?.role] || '独立运行'], ['对端桶', rule ? `${rule.peer.site_id} · ${rule.peer.region} · ${rule.peer.tenant}/${rule.peer.bucket}` : '—'],
    ['规则修订', rule?.rule_rev ?? '—'], ['写入代际', rule?.write_epoch ?? '—'],
    ['初始快照水位', rule?.snapshot_seq ?? '—'], ['复制处理水位', ready ? progress.processed_seq : '—'],
    ['最后无缺口水位', ready ? progress.gap_free_seq : '—'],
    ['本站末序号', rule?.local_seq ?? '—'], ['最早待复制', progress?.next_seq ?? '—'],
    ['待复制时间', progress?.oldest_pending_ms === undefined ? '—' : (progress.oldest_pending_ms / 1000).toFixed(2) + ' 秒'],
    ['最后确认', stamp(rule?.last_copied_at)], ['已记录的缺口', progress?.retired_gaps.map(gapLabel).join('、') || '无'],
    ['缺失片号', progress?.missing_parts.join('、') || '无已知缺片'],
    ['缺失分片摘要', progress?.missing_hashes.join('、') || '—'],
    ['上次复制问题', {PEER_COPY_FAILED: '对端复制失败', SOURCE_DATA_UNAVAILABLE: '源数据无可核验副本'}[rule?.last_error] || '—'],
  ]);
  byID('dr-pairing').hidden = !site || !admin || ready;
  byID('dr-confirm').hidden = !rule;
  byID('dr-offer').hidden = !admin;
  if (site && admin && !ready) {
    updateOfferContext();
    if (rule) pairingContext('dr-confirm-context', rule.local, rule.peer, rule.role, rule.rule_rev);
  }
  byID('dr-catalog').hidden = !ready;
  byID('dr-create-point').hidden = !admin;
  byID('dr-switch').hidden = !ready;
  byID('dr-fence').hidden = !admin || !ready || rule.role === 'standby';
  byID('dr-rejoin').hidden = !admin || !ready || rule.role !== 'isolated';
  byID('dr-preview').hidden = !ready || rule.role !== 'standby';
  byID('dr-exercises').hidden = !ready;
  if (!ready) return;
  const [points, reports] = await Promise.all([data(bucketAPI('recovery-points', {limit: 100})),
    data(bucketAPI('replication/exercises', {limit: 100})), byID('dr-queue').hidden ? null : loadReplicationQueue(revision)]);
  if (revision !== state.revision) return;
  const choices = byID('dr-point');
  choices.replaceChildren(...points.map(point => new Option(
    `#${point.recovery_point_id} · 水位 ${point.checkpoint_seq} · ${drCheck[point.state]}`, point.recovery_point_id)));
  const chosen = points.find(point => String(point.recovery_point_id) === dr.pointID)
    || points.find(point => point.active && point.state === 'verified') || points[0];
  choices.value = chosen ? String(chosen.recovery_point_id) : '';
  byID('dr-recovery-direction').textContent = rule.role === 'standby'
    ? `${siteLabel(rule.peer)} → ${siteLabel(rule.local)}`
    : `${siteLabel(rule.local)} → ${siteLabel(rule.peer)}`;
  const catalog = byID('dr-point-rows');
  catalog.replaceChildren();
  for (const point of points) {
    const id = String(point.recovery_point_id);
    const select = action('#' + id, () => openDRPoint(id));
    select.dataset.point = id;
    row(catalog, [select, stamp(point.created_at), point.checkpoint_seq, point.verified_at ? stamp(point.verified_at) : '暂无校验',
      drCheck[point.state] + (point.active ? '' : ' · 已过期')]);
  }
  if (!points.length) empty(catalog, 5, '暂无恢复点');
  byID('dr-open-point').hidden = !points.length;
  const entries = byID('dr-reports');
  entries.replaceChildren();
  const phases = reports.flatMap(report => report.catch_up ? [report, {
    ...report, ...report.catch_up, action: 'catch_up', active_site: report.site_id, gap_range: [],
  }] : [report]);
  phases.sort((left, right) => Date.parse(right.recorded_at) - Date.parse(left.recorded_at));
  for (const report of phases) {
    const label = report.action === 'catch_up' ? '复制追平' : report.action === 'promote'
      ? (report.write_epoch % 2 === 1 ? '回切原主站' : '切换至备站') : drEvent[report.action];
    const point = report.recovery_point_id ? action(`清单 #${report.recovery_point_id}`, async () => {
      await openDRPoint(String(report.recovery_point_id));
      if (state.view === 'disaster' && dr.pointID === String(report.recovery_point_id)) byID('dr-manifest-title').focus();
    }) : '—';
    row(entries, [report.exercise_id, label, `${report.active_site || '无'} · ${report.write_epoch}`,
      report.checkpoint, report.source_high_water, gapLabel(report.gap_range),
      report.action === 'fence' ? '—' : report.elapsed_ms + ' ms', new Date(report.recorded_at).toISOString(), point]);
  }
  if (!reports.length) empty(entries, 9, '暂无演练记录');
  if (chosen) await openDRPoint(String(chosen.recovery_point_id), 0, revision);
  else {
    dr.pointID = '';
    byID('dr-manifest').hidden = true;
  }
}

function exerciseVersionLocator(site, entry) {
  return {bucket: site.bucket, pair: dr.rule.pair_id, site: site.site_id, sequence: String(entry.source_seq),
    key: entry.object_key, kind: entry.kind, sha256: entry.sha256 || ''};
}

async function openExerciseVersion(locator, source) {
  const revision = state.revision;
  const {bucket, pair, site, sequence, key, kind, sha256} = locator;
  if (!state.buckets.has(bucket) || !/^[1-9][0-9]*$/.test(sequence) || !/^[0-9a-f]{64}$/.test(pair)) {
    throw new Error('此演练版本路径无效或当前凭据无权访问该存储桶');
  }
  const path = `/v1/buckets/${encodeURIComponent(bucket)}/replication/versions/${sequence}?${query({pair, site})}`;
  const version = await data(path);
  if (revision !== state.revision) return;
  if (version.object_key !== key || version.kind !== kind || (version.sha256 || '') !== sha256) {
    throw new Error('站点版本与恢复清单不一致');
  }
  state.bucket = bucket;
  byID('bucket').value = bucket;
  await chooseView('objects');
  if (state.revision === revision + 1) await openDetails(version, source);
}

async function openExerciseVersionFromURL() {
  const fragment = new URLSearchParams(location.hash.slice(1));
  if (!fragment.has('exercise-version')) return;
  const locator = Object.fromEntries(fragment);
  try { await openExerciseVersion(locator); }
  catch (error) { message('message', error.message, true); }
}

function exercisePeerLink(entry) {
  const path = '/#' + query({'exercise-version': '1', ...exerciseVersionLocator(dr.rule.peer, entry)});
  if (!dr.peerOrigin) {
    return action('复制对端路径', async () => {
      await navigator.clipboard.writeText(path);
      message('dr-version-note', '已复制路径。请附到已核验的对端工作台地址，打开后用对端凭据登录。');
    }, 'object-key', 'dr-version-note');
  }
  const link = element('a', '打开对端版本', 'object-key');
  link.href = dr.peerOrigin + path;
  link.target = '_blank';
  link.rel = 'noopener noreferrer';
  return link;
}

async function loadReplicationQueue(revision = state.revision, append = false) {
  const result = await data(bucketAPI('replication/queue', {after: dr.queueAfter || undefined}));
  if (revision !== state.revision) return;
  const rows = byID('dr-queue-rows');
  const previous = rows.rows.length;
  for (const item of result.entries) {
    const control = action(`#${item.source_seq}`, () => showReplicationQueueEntry(item, control));
    control.dataset.sequence = item.source_seq;
    row(rows, [control, item.object_key, stamp(item.queued_at), drQueueState[item.state]]);
  }
  if (!rows.rows.length) empty(rows, 4, '暂无待复制版本');
  dr.queueAfter = result.next_after;
  byID('dr-queue-more').hidden = !dr.queueAfter;
  if (append) (rows.rows[previous]?.querySelector('button') || byID('dr-queue-title')).focus();
}

async function showReplicationQueueEntry(item, control) {
  const revision = state.revision;
  const request = ++dr.queueRequest;
  const standby = dr.rule.role === 'standby';
  const verification = standby ? await optionalDR(bucketAPI(`replication/queue/${item.source_seq}`)) : null;
  if (revision !== state.revision || request !== dr.queueRequest) return;
  for (const button of byID('dr-queue-rows').querySelectorAll('button')) button.removeAttribute('aria-current');
  control.setAttribute('aria-current', 'true');
  dr.queueEntry = item;
  const title = byID('dr-queue-version');
  title.textContent = `源版本 #${item.source_seq}`;
  let missing = '请在备站查询接收结果';
  if (standby) missing = verification ? '无' : '版本已离开当前队列，请刷新';
  if (verification?.missing_parts.length) {
    missing = verification.missing_parts.map((part, index) => `#${part} · ${verification.missing_hashes[index]}`).join('\n');
  }
  const order = !standby && dr.nextSequence && dr.nextSequence !== item.source_seq ? ` · 等待 #${dr.nextSequence}` : '';
  description(byID('dr-queue-facts'), [
    ['对象键', item.object_key], ['类型', item.kind === 'delete_marker' ? '删除标记' : '对象'],
    ['SHA-256', item.sha256 || '—'], ['状态', drQueueState[item.state] + order], ['缺失分片', missing],
  ]);
  byID('dr-retry').hidden = standby || !state.buckets.get(state.bucket)?.can_admin || dr.nextSequence !== item.source_seq;
  byID('dr-queue-detail').hidden = false;
  title.focus();
}

function drTicket(label, ticket) {
  byID('dr-ticket-label').textContent = label;
  byID('dr-ticket').value = ticket;
  byID('dr-ticket-panel').hidden = false;
}

function pointAPI(resource = '', params) {
  if (!dr.pointID) throw new Error('请打开一个恢复点');
  return bucketAPI('recovery-points/' + dr.pointID + resource, params);
}

async function openDRPoint(point, after = 0, revision = state.revision) {
  const next = point !== dr.pointID;
  if (next) {
    byID('dr-prefix').value = '';
    byID('dr-manifest').hidden = true;
    dr.page = null;
    dr.after = 0;
  }
  dr.pointID = point;
  discardPreview();
  const page = await data(pointAPI('', {prefix: byID('dr-prefix').value, limit: 50, after: after || ''}));
  if (revision !== state.revision || point !== dr.pointID) return;
  dr.page = page;
  dr.after = after;
  byID('dr-point').value = point;
  for (const control of byID('dr-point-rows').querySelectorAll('[data-point]')) {
    control.setAttribute('aria-current', String(control.dataset.point === point));
  }
  const item = page.point;
  const pending = item.state === 'pending';
  const table = byID('dr-entries');
  table.replaceChildren();
  description(byID('dr-point-status'), [
    ['恢复点', '#' + item.recovery_point_id], ['核验状态', drCheck[item.state] + (item.active ? '' : ' · 已过期')],
    ['所选站点', siteLabel(dr.rule?.local)], ['生成时间', stamp(item.created_at)], ['最近校验', item.verified_at ? stamp(item.verified_at) : '暂无校验'],
    ['确认水位', item.checkpoint_seq], ['核验水位', item.verified_seq], ['清单摘要', item.manifest_hash],
    ['版本数', item.version_count], ['已核验对象', item.verified_objects], ['删除标记', item.delete_markers],
    ['已回收对象', item.pruned_objects], ['受损对象', item.damaged_objects], ['有效至', stamp(item.expires_at)],
  ]);
  for (const entry of page.entries) {
    const version = action('#' + entry.version_id, () => openExerciseVersion(exerciseVersionLocator(dr.rule.local, entry), version),
      'object-key', 'dr-version-note');
    const links = element('div', undefined, 'dr-version-links');
    links.append(version, exercisePeerLink(entry));
    row(table, [entry.source_seq, entry.object_key, links, size(entry.bytes), drCheck[entry.result]]);
  }
  if (!page.entries.length) empty(table, 5, '此页无匹配版本');
  byID('dr-verify').hidden = !pending || !item.active || !state.buckets.get(state.bucket)?.can_admin;
  byID('dr-restore').hidden = pending || !item.active || !page.entries.length;
  byID('dr-attest').hidden = pending;
  byID('dr-compare').hidden = pending;
  byID('dr-more').hidden = !page.next;
  byID('dr-manifest').hidden = false;
  message('dr-version-note');
  message('dr-comparison');
}

async function drSubmit(path, payload, action) {
  const identity = path + ' ' + JSON.stringify(payload);
  if (action && !dr.retries.has(identity)) dr.retries.set(identity, action + '-' + crypto.randomUUID());
  const result = await data(path, {method: 'POST', json: payload,
    headers: action ? {'Idempotency-Key': dr.retries.get(identity)} : {}});
  if (action) dr.retries.delete(identity);
  return result;
}

function submitDR(form, handler) {
  listen(form, 'submit', async (event) => {
    event.preventDefault();
    const submitter = event.submitter;
    submitter.disabled = true;
    try { await handler(); } finally { submitter.disabled = false; }
  });
}

listen('dr-offer', 'input', updateOfferContext);
submitDR('dr-offer', async () => {
  const offer = await drSubmit(bucketAPI('replication/offer'), {
    role: byID('dr-role').value, hash: 'sha256', peer: offerPeer(),
  });
  drTicket('本站配对凭据 · 有效至 ' + stamp(offer.expires_at), offer.ticket);
  await reloadDR();
});
submitDR('dr-confirm', async () => {
  await drSubmit(bucketAPI('replication/confirm'), {peer_ticket: byID('dr-peer-ticket').value.trim(), expected_revision: dr.rule?.rule_rev});
  byID('dr-confirm').reset();
  await reloadDR();
});
submitDR('dr-retry', async () => {
  const sequence = dr.queueEntry?.source_seq;
  if (!sequence || sequence !== dr.nextSequence) return;
  await drSubmit(bucketAPI('replication/retry'), {source_seq: sequence});
  await reloadDR();
  if (state.view === 'disaster') byID('dr-queue-title').focus();
});
listen('dr-queue-more', 'click', async () => {
  const more = byID('dr-queue-more');
  more.disabled = true;
  try { await loadReplicationQueue(state.revision, true); } finally { more.disabled = false; }
});
submitDR('dr-create-point', async () => {
  const checkpoint = byID('dr-create-checkpoint').valueAsNumber;
  const point = await drSubmit(bucketAPI('recovery-points'), {prefix: byID('dr-create-prefix').value,
    checkpoint_seq: Number.isNaN(checkpoint) ? undefined : checkpoint});
  byID('dr-prefix').value = '';
  dr.pointID = String(point.recovery_point_id);
  await reloadDR();
});
submitDR('dr-open-point', () => openDRPoint(byID('dr-point').value));
submitDR('dr-prefix-form', () => openDRPoint(dr.pointID));
listen('dr-more', 'click', () => openDRPoint(dr.pointID, dr.page.next));
listen('dr-verify', 'click', async () => {
  const button = byID('dr-verify');
  button.disabled = true;
  try {
    await drSubmit(pointAPI('/verify'), {verified_seq: dr.page.point.verified_seq, limit: 32});
    await reloadDR();
  } finally { button.disabled = false; }
});
listen('dr-attest', 'click', async () => {
  const result = await data(pointAPI('/attestation'));
  drTicket('恢复点对账凭据', result.attestation);
});
submitDR('dr-compare', async () => {
  const report = await drSubmit(pointAPI('/compare'), {peer_attestation: byID('dr-peer-attestation').value.trim()});
  message('dr-comparison',
    `清单摘要${report.manifests_match ? '一致' : '有差异'}。本站 ${report.local.version_count} 个版本、${report.local.delete_markers} 个删除标记、${report.local.damaged_objects} 个受损对象。对端 ${report.peer.version_count} 个版本、${report.peer.delete_markers} 个删除标记、${report.peer.damaged_objects} 个受损对象。`,
    !report.manifests_match || !report.both_complete);
});
listen('dr-restore', 'click', async () => {
  const url = pointAPI('/restore.zip', {prefix: byID('dr-prefix').value, after: dr.after || ''});
  const name = `recovery-${dr.pointID}-${dr.after}.zip`;
  const bytes = dr.page.entries.reduce((sum, entry) => sum + (entry.result === 'verified' ? entry.bytes : 0), 0);
  if (bytes > 64 * MiB) {
    if (!window.showSaveFilePicker) throw new Error('此页超过 64 MiB，请缩小前缀范围或用 API 下载。');
    const destination = await window.showSaveFilePicker({suggestedName: name});
    const response = await request(url);
    await response.body.pipeTo(await destination.createWritable());
  } else saveDownload(await (await request(url)).blob(), name);
});
submitDR('dr-fence', async () => {
  const receipt = await drSubmit(bucketAPI('replication/fence'), {expected_epoch: dr.rule.write_epoch, reason: byID('dr-fence-reason').value}, 'fence');
  byID('dr-fence').reset();
  drTicket('隔离凭据 · 15 分钟内用于对端切换', receipt.isolation_receipt);
  await reloadDR();
});
for (const id of ['dr-known-high', 'dr-isolation']) listen(id, 'input', discardPreview);
submitDR('dr-preview', async () => {
  const selection = dr.page;
  const proof = byID('dr-isolation').value.trim();
  const knownHigh = byID('dr-known-high').valueAsNumber || 0;
  const result = await drSubmit(pointAPI('/preview'), {known_source_high_water: knownHigh,
    isolation_receipt: proof});
  if (state.view !== 'disaster' || dr.page !== selection || byID('dr-isolation').value.trim() !== proof ||
      (byID('dr-known-high').valueAsNumber || 0) !== knownHigh) return;
  dr.preview = {...result, proof};
  description(byID('dr-preview-result'), [
    ['恢复点', '#' + result.point.recovery_point_id], ['当前源站', siteLabel(result.rule.peer)], ['拟切站', siteLabel(result.rule.local)],
    ['主站隔离', result.isolation_verified ? '隔离凭据已核验' : '隔离依据尚未核验'],
    ['源站末序号', result.known_source_high_water || '未知'], ['可确认水位', result.point.checkpoint_seq],
    ['待核区间', gapLabel(result.gap_range)], ['已核验对象', result.confirmed_objects],
    ['操作范围', result.can_promote ? '可提升为写站' : '只读演练'],
  ]);
  if (!result.isolation_verified) {
    const link = action('定位隔离凭据', () => byID('dr-isolation').focus());
    byID('dr-preview-result').append(element('dt', '隔离条件'));
    const detail = element('dd');
    detail.append(link);
    byID('dr-preview-result').append(detail);
  }
  byID('dr-preview-result').hidden = false;
  byID('dr-promote').hidden = !result.can_promote;
});
submitDR('dr-promote', async () => {
  if (!dr.preview?.can_promote) return;
  const receipt = await drSubmit(pointAPI('/promote'), {expected_epoch: dr.preview.rule.write_epoch,
    isolation_receipt: dr.preview.proof, accepted_gap: dr.preview.gap_range}, 'promote');
  drTicket('提升凭据 · 用于原站以备站身份重新接入', receipt.promotion_receipt);
  byID('dr-preview').reset();
  await reloadDR();
});
submitDR('dr-rejoin', async () => {
  await drSubmit(bucketAPI('replication/rejoin'), {expected_epoch: dr.rule.write_epoch,
    promotion_receipt: byID('dr-promotion').value.trim()}, 'rejoin');
  byID('dr-rejoin').reset();
  await reloadDR();
});

async function reloadDR() {
  await refreshBuckets();
  if (state.view === 'disaster') await chooseView('disaster');
}
