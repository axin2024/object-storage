const assert = require('node:assert/strict');
const {createHash} = require('node:crypto');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const {chromium} = require(process.env.OBJECT_STORAGE_PLAYWRIGHT_MODULE || 'playwright');

async function useKey(page, control) {
  await control.waitFor();
  for (let step = 0; step < 160; step++) {
    if (await control.evaluate(node => node === document.activeElement)) {
      await page.keyboard.press('Enter');
      return;
    }
    await page.keyboard.press('Tab');
  }
  throw new Error(`Could not reach ${control} using Tab`);
}

async function capture(page, name) {
  const evidence = process.env.OBJECT_STORAGE_BROWSER_EVIDENCE;
  if (evidence) await page.screenshot({path: join(evidence, `${name}.png`)});
}

async function authenticate(page, token, bucket = process.env.OBJECT_STORAGE_BROWSER_BUCKET) {
  await page.getByLabel('访问令牌').fill(token);
  await page.getByRole('button', {name: '连接工作台'}).click();
  await page.locator('#bucket').selectOption(bucket);
}

async function connect(page, origin, token, bucket) {
  await page.goto(origin, {timeout: 8000});
  await authenticate(page, token, bucket);
}

async function checkPublicGates(browser, page, origin, token, version) {
  const qa = process.env.OBJECT_STORAGE_BROWSER_QA;
  const output = process.env.OBJECT_STORAGE_BROWSER_EVIDENCE;
  if (!qa || !output) return;
  const {captureVisualStates} = require(join(qa, 'visual-check.cjs'));
  const {measureColdLoads} = require(join(qa, 'cold-load.cjs'));
  const {measureLoadedTabs} = require(join(qa, 'loaded-tabs.cjs'));
  const prepare = current => authenticate(current, token);
  await captureVisualStates(chromium, {
    project: 'object-storage', executablePath: process.env.OBJECT_STORAGE_BROWSER_EXECUTABLE,
    output: join(output, 'visual'), target: origin, prepare,
    content: '#object-rows', control: '#object-rows button.object-key',
    exercise: async current => {
      await current.keyboard.press('Enter');
      await current.locator('#object-detail').getByText(version.sha256, {exact: true}).waitFor();
    },
  });
  await measureColdLoads(browser, {
    project: 'object-storage', target: new URL(origin).href, selector: '#object-rows button.object-key', prepare,
    output: join(output, 'cold-load.json'), milestones: ['navigation', 'browser credential entry', 'bucket selection', 'version key visible'],
  });
  await page.goto(origin);
  await prepare(page);
  for (const width of [1280, 390]) {
    await page.setViewportSize({width, height: 844});
    await measureLoadedTabs(page, {
      project: 'object-storage', output: join(output, `loaded-tabs-${width}.json`),
      switches: [{label: '对象与版本 → 容量与审计', control: '[data-view="usage"]', feedback: '[data-view="usage"][aria-current="page"]',
        prepare: async current => {
          await current.locator('[data-view="usage"]').click();
          await current.locator('#usage:not([hidden])').waitFor();
          await current.locator('[data-view="objects"]').click();
          await current.locator('#object-rows button.object-key').waitFor();
        }}],
    });
  }
}

async function checkObjectPagination(page, origin) {
  const prefix = 'reports/paged/';
  const keys = Array.from({length: 42}, (_, index) => `${prefix}${String(index + 1).padStart(2, '0')}.bin`);
  const byte = Buffer.from([43]);
  const sha256 = createHash('sha256').update(byte).digest('hex');
  const headers = {Authorization: `Bearer ${process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN}`};
  const uploadURL = `${origin}/v1/buckets/${process.env.OBJECT_STORAGE_BROWSER_BUCKET}/uploads`;
  const fixture = async (key) => {
    const created = await page.request.post(uploadURL, {headers, data: {object_key: key, planned_bytes: byte.length}});
    assert.ok(created.ok(), `Create fixture ${key}`);
    const {upload_id} = await created.json();
    const path = `${origin}/v1/uploads/${upload_id}`;
    const part = await page.request.put(`${path}/parts/1`, {headers: {...headers, 'X-Checksum-SHA256': sha256}, data: byte});
    assert.ok(part.ok(), `Upload fixture ${key}`);
    const completed = await page.request.post(`${path}/complete`, {headers, data: {parts: [{part_number: 1, sha256}]}});
    assert.ok(completed.ok(), `Publish fixture ${key}`);
  };
  for (const key of [...keys, 'reports/outside.bin']) await fixture(key);

  await page.getByLabel('包含历史版本').uncheck();
  await page.getByLabel('键前缀').fill(prefix);
  await useKey(page, page.getByRole('button', {name: '筛选', exact: true}));
  const more = page.getByRole('button', {name: '下一页', exact: true});
  await more.waitFor();
  const rows = page.locator('#object-rows .object-key');
  assert.deepEqual(await rows.allTextContents(), keys.slice(0, 40));
  await more.press('Enter');
  const last = page.getByRole('button', {name: keys.at(-1), exact: true});
  await last.waitFor();
  assert.deepEqual(await rows.allTextContents(), keys);
  for (const width of [1280, 390]) {
    await page.setViewportSize({width, height: 844});
    await last.press('Enter');
    await page.getByRole('heading', {name: keys.at(-1), exact: true}).waitFor();
    await page.locator('#object-detail').getByText('1 B', {exact: true}).waitFor();
    assert.equal(await page.locator('#range-end').inputValue(), '0');
    await page.locator('#details').getByRole('button', {name: '关闭', exact: true}).press('Enter');
    await page.locator('#details').waitFor({state: 'hidden'});
    await page.waitForFunction(key => document.activeElement?.textContent === key, keys.at(-1));
    assert.equal(await page.getByLabel('键前缀').inputValue(), prefix);
    assert.deepEqual(await rows.allTextContents(), keys);
    await capture(page, `object-page-retained-${width}`);
  }
  return {prefix, first_page: 40, loaded: keys.length, returned_to: keys.at(-1)};
}

async function checkObjects(browser, page, origin, errors) {
  const key = 'reports/2026/11/' + 'very-long-versioned-object-name-'.repeat(5) + 'file.bin';
  const content = Buffer.alloc(4 * 1024 * 1024 + 1024, 37);
  const file = {name: 'fixture.bin', mimeType: 'application/octet-stream', buffer: content};
  const first = page.waitForResponse(response => /\/parts\/1$/.test(response.url()) && response.request().method() === 'PUT');
  const parts = [];
  page.on('request', request => {
    if (request.method() === 'PUT' && /\/parts\/\d+$/.test(request.url())) parts.push(new URL(request.url()).pathname);
  });
  await page.route('**/parts/2', route => route.abort('connectionreset'), {times: 1});
  await page.getByRole('button', {name: '上传会话'}).click();
  await page.locator('#object-key').fill(key);
  await page.locator('#upload-file').setInputFiles(file);
  await page.locator('#send-upload').press('Enter');
  assert.equal((await first).ok(), true);
  await page.locator('#transfer-summary-text').filter({hasText: /可重新核对分片后续传/}).waitFor();
  const session = (await page.locator('#transfer-summary-text').textContent()).match(/会话 ([0-9a-f]{32})/)[1];
  await capture(page, 'interrupted-upload-1280');

  await connect(page, origin, process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN);
  await page.setViewportSize({width: 390, height: 844});
  await page.getByRole('button', {name: '上传会话'}).click();
  await page.locator('#upload-id').fill(session);
  await page.getByRole('button', {name: '打开会话'}).click();
  await page.getByRole('heading', {name: '继续上传'}).waitFor();
  assert.match(await page.locator('#upload-info').textContent(), /剩余1(?:\.0)? KiB/);
  await page.locator('#upload-file').setInputFiles(file);
  const [completed] = await Promise.all([
    page.waitForResponse(response => response.url().endsWith(`/uploads/${session}/complete`)),
    page.locator('#send-upload').click(),
  ]);
  assert.equal(completed.ok(), true);
  const version = await completed.json();
  assert.equal(version.sha256, createHash('sha256').update(content).digest('hex'));
  assert.deepEqual(parts, [1, 2, 2].map(number => `/v1/uploads/${session}/parts/${number}`));
  await capture(page, 'resumed-upload-390');
  await page.getByRole('button', {name: '查看发布版本'}).waitFor();
  await page.locator('[data-view="usage"]').click();
  await page.getByRole('button', {name: '查看发布版本'}).click();
  await page.locator('#details:modal').waitFor();
  assert.equal(await page.locator('#detail-heading').textContent(), key);
  await page.getByRole('button', {name: '本对象的版本'}).click();
  await page.locator('#version-history [aria-current="true"]').filter({hasText: `#${version.version_id}`}).waitFor();
  for (const width of [390, 320]) {
    await page.setViewportSize({width, height: 844});
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  }
  await page.setViewportSize({width: 1280, height: 900});
  await page.locator('#object-grid #details[open]:not(:modal)').waitFor();
  await page.context().grantPermissions(['clipboard-read', 'clipboard-write'], {origin});
  await useKey(page, page.locator('#copy-version-path'));
  await page.locator('#detail-note').filter({hasText: '已复制存储桶和对象路径'}).waitFor();
  const fullPath = process.env.OBJECT_STORAGE_BROWSER_BUCKET + '/' + key;
  assert.equal(await page.evaluate(() => navigator.clipboard.readText()), fullPath);
  const [report] = await Promise.all([
    page.waitForResponse(response => new URL(response.url()).pathname.endsWith('/object-report.json')),
    useKey(page, page.locator('#show-replicas')),
  ]);
  assert.equal(report.status(), 200);
  const replicas = await report.json();
  assert.equal(replicas.version.version_id, version.version_id);
  assert.equal(replicas.parts.length, 2);
  const replicaRows = page.locator('#replica-rows tr');
  await replicaRows.nth(1).waitFor();
  assert.deepEqual(await replicaRows.locator('td:nth-child(2)').allTextContents(), replicas.parts.map(part => part.replicas[0].node));
  assert.deepEqual(await replicaRows.locator('td:nth-child(4)').allTextContents(), ['已核验', '已核验']);
  assert.equal(await page.locator('#replica-heading').evaluate(node => node === document.activeElement), true);
  await capture(page, 'verified-replica-positions-1280');
  const reader = await browser.newPage({viewport: {width: 390, height: 844}});
  try {
    await connect(reader, origin, process.env.OBJECT_STORAGE_BROWSER_READER);
    await useKey(reader, reader.locator('#object-rows button.object-key'));
    await reader.locator('#integrity-rows tr').first().waitFor();
    assert.equal(await reader.locator('#show-replicas').isVisible(), false);
    const denied = await reader.request.get(report.url(), {headers: {Authorization: `Bearer ${process.env.OBJECT_STORAGE_BROWSER_READER}`}});
    assert.equal(denied.status(), 403);
  } finally {
    await reader.context().close();
  }
  await page.locator('#range-start').fill('1');
  await page.locator('#range-end').fill('3');
  const [download] = await Promise.all([
    page.waitForEvent('download'), page.getByRole('button', {name: '读取这一段'}).click(),
  ]);
  assert.deepEqual(readFileSync(await download.path()), content.subarray(1, 4));

  await page.getByRole('button', {name: '归档保护与解除'}).click();
  assert.equal(await page.locator('#archive-version').inputValue(), String(version.version_id));
  const future = new Date(Date.now() + 2 * 86400000);
  const localFuture = new Date(future.getTime() - future.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
  await page.locator('#archive-until').fill(localFuture);
  await page.locator('#archive-reason').fill('独立复核演练');
  const [protectedResponse] = await Promise.all([
    page.waitForResponse(response => response.request().method() === 'PUT' && response.url().endsWith('/archive')),
    page.getByRole('button', {name: '保存保护'}).click(),
  ]);
  assert.equal(protectedResponse.status(), 200);
  const protection = await protectedResponse.json();
  assert.equal(protection.version_id, version.version_id);
  assert.equal(Date.parse(protection.retain_until), Date.parse(localFuture));
  await page.locator('#archive-status').getByText('🔒 已冻结', {exact: true}).waitFor();
  await capture(page, 'frozen-version-1280');
  await page.locator('#archive-release-reason').fill('已复核历史归档');
  await page.getByRole('button', {name: '提交复核'}).click();
  const [selfReview] = await Promise.all([
    page.waitForResponse(response => response.url().endsWith('/approve')),
    page.getByRole('button', {name: '确认解除'}).click(),
  ]);
  assert.equal(selfReview.status(), 403);
  await page.getByText(/需由另一张存储桶管理员凭据/).waitFor();
  assert.equal(await page.locator('#archive-version').inputValue(), String(version.version_id));
  await capture(page, 'release-denied-1280');
  await page.setViewportSize({width: 390, height: 844});
  await capture(page, 'release-denied-390');
  const reviewer = await browser.newPage({viewport: {width: 390, height: 844}});
  reviewer.setDefaultTimeout(8000);
  reviewer.on('pageerror', error => errors.push(error.message));
  await connect(reviewer, origin, process.env.OBJECT_STORAGE_BROWSER_REVIEWER);
  await reviewer.getByRole('button', {name: '版本归档'}).click();
  await reviewer.locator('#archive-version').fill(String(version.version_id));
  await reviewer.getByRole('button', {name: '查询归档保护'}).click();
  await reviewer.getByRole('button', {name: '确认解除'}).click();
  await reviewer.locator('#archive-status').getByText('🔒 保留期内', {exact: true}).waitFor();
  await page.getByRole('button', {name: '查询归档保护'}).click();
  await page.locator('#archive-status').getByText('🔒 保留期内', {exact: true}).waitFor();
  await capture(page, 'retained-after-thaw-390');
  await useKey(page, page.getByRole('button', {name: '返回原版本'}));
  await page.locator('#object-detail').getByText(version.sha256, {exact: true}).waitFor();
  assert.equal(await page.locator('#detail-heading').textContent(), key);
  await capture(page, 'returned-to-original-version-390');
  await checkPublicGates(browser, page, origin, process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN, version);
  if (await page.locator('#details:modal').isVisible()) await page.keyboard.press('Escape');
  await page.getByRole('button', {name: '容量与审计'}).click();
  await page.locator('#quota-form:not([hidden])').waitFor();
  assert.ok(Number(await page.locator('#quota-bytes').inputValue()) > content.length);
  await page.locator('#audit-rows tr').filter({hasText: key}).filter({hasText: '发布对象'}).first().waitFor();
  const nextContent = Buffer.from('revised report fixture');
  await page.getByRole('button', {name: '上传会话'}).click();
  await page.locator('#object-key').fill(key);
  await page.locator('#upload-file').setInputFiles({...file, buffer: nextContent});
  const [nextCompleted] = await Promise.all([
    page.waitForResponse(response => /\/uploads\/[^/]+\/complete$/.test(response.url())),
    useKey(page, page.locator('#send-upload')),
  ]);
  assert.equal(nextCompleted.ok(), true);
  const replacement = await nextCompleted.json();
  assert.equal(replacement.object_key, key);
  assert.notEqual(replacement.version_id, version.version_id);
  assert.equal(replacement.sha256, createHash('sha256').update(nextContent).digest('hex'));
  assert.ok(Date.parse(replacement.created_at) > Date.parse(version.created_at));
  await page.getByRole('button', {name: '查看发布版本'}).waitFor();
  const bucket = process.env.OBJECT_STORAGE_BROWSER_BUCKET;
  const versionPath = new URL(`/v1/buckets/${bucket}/object`, origin);
  versionPath.searchParams.set('key', key);
  versionPath.searchParams.set('expected_version', replacement.version_id);
  const deleted = await page.request.delete(versionPath.href, {
    headers: {Authorization: `Bearer ${process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN}`},
  });
  assert.equal(deleted.status(), 200);
  const marker = await deleted.json();
  assert.equal(marker.kind, 'delete_marker');
  await page.locator('[data-view="objects"]').click();
  await page.getByLabel('包含历史版本').check();
  await page.getByRole('button', {name: '筛选', exact: true}).click();
  const markerRow = page.locator('#object-rows tr').filter({hasText: key}).filter({hasText: '删除标记'});
  await useKey(page, markerRow.getByRole('button', {name: key, exact: true}));
  await page.locator('#object-detail').getByText('删除标记', {exact: true}).waitFor();
  assert.equal(await page.locator('#download-row').isVisible(), false);
  await useKey(page, page.getByRole('button', {name: '本对象的版本'}));
  const timeline = page.locator('#version-history');
  await timeline.getByText('删除标记', {exact: true}).waitFor();
  const displayedVersions = [];
  for (const item of [marker, replacement, version]) {
    const date = await page.evaluate(value => new Date(value).toLocaleString('zh-CN', {hour12: false}), item.created_at);
    const label = `版本 #${item.version_id} · ${date}`;
    const row = timeline.getByRole('listitem').filter({has: page.getByRole('button', {name: label, exact: true})});
    const summary = item.kind === 'delete_marker' ? '删除标记' : `数据版本 · ${item.sha256}`;
    await row.getByText(summary, {exact: true}).waitFor();
    displayedVersions.push({label, created_at: item.created_at, summary});
  }
  assert.deepEqual(await timeline.getByRole('button').allTextContents(), displayedVersions.map(item => item.label));
  await capture(page, 'retained-version-and-delete-marker-390');
  await useKey(page, timeline.getByRole('button', {name: new RegExp(`^版本 #${version.version_id} ·`)}));
  await page.locator('#object-detail').getByText(version.sha256, {exact: true}).waitFor();
  const [originalDownload] = await Promise.all([
    page.waitForEvent('download'), useKey(page, page.getByRole('button', {name: '下载此版本'})),
  ]);
  assert.equal(createHash('sha256').update(readFileSync(await originalDownload.path())).digest('hex'), version.sha256);
  await page.keyboard.press('Escape');
  const pagination = await checkObjectPagination(page, origin);
  return {phase: 'objects', chrome_version: browser.version(), upload_session: session, version: version.version_id, sha256: version.sha256,
    uploaded_part_numbers: parts.filter(path => path.includes(`/${session}/`)).map(path => Number(path.split('/').at(-1))),
    self_review_http: selfReview.status(),
    reviewed_by_independent_credential: true, replica_nodes: replicas.parts.map(part => part.replicas[0].node),
    reader_report_http: 403, copied_path_verified: true, usage_publish_audit_verified: true,
    retained_until: protection.retain_until, delete_marker: marker.version_id, original_readable_from_history: true,
    displayed_versions: displayedVersions, pagination,
    desktop_width: 1280, mobile_widths: [390, 320]};
}

async function checkIntegrity(page, origin, expectedVersion) {
  const key = process.env.OBJECT_STORAGE_BROWSER_INTEGRITY_KEY;
  const part = process.env.OBJECT_STORAGE_BROWSER_INTEGRITY_PART;
  const state = process.env.OBJECT_STORAGE_BROWSER_INTEGRITY_STATE;
  const check = Number(process.env.OBJECT_STORAGE_BROWSER_INTEGRITY_ATTEMPT);
  const mismatch = Number(process.env.OBJECT_STORAGE_BROWSER_MISMATCH_ATTEMPT);
  const expected = process.env.OBJECT_STORAGE_BROWSER_INTEGRITY_EXPECTED;
  const observed = process.env.OBJECT_STORAGE_BROWSER_INTEGRITY_OBSERVED.split(',');
  const widths = [1280, 390];
  for (const width of widths) {
    await page.setViewportSize({width, height: 900});
    await connect(page, origin, process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN);
    await page.locator('#prefix').fill(key);
    await page.getByLabel('包含历史版本').check();
    await page.getByRole('button', {name: '筛选', exact: true}).click();
    const object = page.locator('#object-rows tr').filter({hasNotText: /删除标记|已清理/});
    await useKey(page, object.getByRole('button', {name: key, exact: true}));
    assert.equal(await page.locator('#object-detail').getByText('版本 ID', {exact: true}).evaluate(node => node.nextElementSibling.textContent), expectedVersion);
    const panel = page.locator('#integrity-table');
    const evidence = panel.locator('.digest-evidence').filter({hasText: `分片 ${part} 的最近摘要差异 · 巡检 #${mismatch}`});
    await evidence.waitFor();
    assert.match(await evidence.evaluate(node => node.closest('tr').previousElementSibling.textContent), new RegExp(`${state} #${check} · `));
    await evidence.getByText('预期 SHA-256', {exact: true}).waitFor();
    await evidence.getByText('实际 SHA-256', {exact: true}).waitFor();
    assert.deepEqual(await evidence.locator('code').allTextContents(), [expected, ...observed]);
    assert.equal(await panel.evaluate(node => node.scrollWidth <= node.clientWidth + 1), true);
    await evidence.scrollIntoViewIfNeeded();
    await capture(page, `digest-${check === mismatch ? 'unrecoverable' : 'repaired'}-${width}`);
  }
  return {phase: 'integrity', version: Number(expectedVersion), part: Number(part), state, check, mismatch, expected, observed, widths};
}

async function checkPairing(browser, primaryOrigin, errors) {
  const standbyOrigin = process.env.OBJECT_STORAGE_BROWSER_PEER_ORIGIN;
  assert.match(standbyOrigin, /^http:\/\/127\.0\.0\.1:\d+$/);
  const [primary, standby] = JSON.parse(process.env.OBJECT_STORAGE_BROWSER_PAIRING_SITES);
  const direction = `${primary.site_id} → ${standby.site_id}`;
  const scopedName = site => `${site.site_id} · ${site.region} · ${site.tenant}/${site.bucket}`;
  const evidence = process.env.OBJECT_STORAGE_BROWSER_EVIDENCE;

  async function issue(origin, token, local, peer, role, width) {
    const page = await browser.newPage({viewport: {width, height: 900}});
    page.setDefaultTimeout(8000);
    page.on('pageerror', error => errors.push(error.message));
    await connect(page, origin, token, local.bucket);
    await page.getByRole('button', {name: '跨站容灾'}).click();
    await useKey(page, page.locator('#dr-pairing summary'));
    const offer = page.locator('#dr-offer');
    await offer.locator('#dr-role').selectOption(role);
    for (const [field, value] of Object.entries({site: peer.site_id, region: peer.region,
      tenant: peer.tenant, bucket: peer.bucket, key: peer.public_key})) {
      await offer.locator('#dr-peer-' + field).fill(value);
    }
    const draft = page.locator('#dr-offer-context');
    await draft.getByText(`${local.site_id} · ${local.region} · ${local.bucket}`, {exact: true}).waitFor();
    await draft.getByText(scopedName(peer), {exact: true}).waitFor();
    await draft.getByText(direction, {exact: true}).waitFor();
    if (evidence) await offer.screenshot({path: join(evidence, `pairing-offer-${width}.png`)});
    const issued = page.waitForResponse(response => response.url().endsWith('/replication/offer'));
    await useKey(page, offer.getByRole('button', {name: '签发十分钟凭据'}));
    const response = await issued;
    assert.equal(response.status(), 200);
    const {rule, ticket, expires_at} = await response.json();
    assert.equal(rule.role, role);
    assert.equal(rule.rule_rev, 1);
    assert.ok(Date.parse(expires_at) > Date.now());
    const signed = page.locator('#dr-confirm-context');
    await signed.getByText(scopedName(local), {exact: true}).waitFor();
    await signed.getByText(scopedName(peer), {exact: true}).waitFor();
    await signed.getByText(direction, {exact: true}).waitFor();
    await signed.getByText('1', {exact: true}).waitFor();
    assert.equal(await page.locator('#dr-ticket').inputValue(), ticket);
    if (evidence) await signed.screenshot({path: join(evidence, `pairing-confirm-${width}.png`)});
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    return {page, ticket};
  }

  async function confirm(page, ticket) {
    await page.locator('#dr-peer-ticket').fill(ticket);
    const response = page.waitForResponse(result => result.url().endsWith('/replication/confirm'));
    await useKey(page, page.getByRole('button', {name: '确认配对'}));
    return response;
  }

  const a = await issue(primaryOrigin, process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN, primary, standby, 'primary', 1440);
  const b = await issue(standbyOrigin, process.env.OBJECT_STORAGE_BROWSER_PEER_TOKEN, standby, primary, 'standby', 390);
  const wrongIssuer = await confirm(a.page, a.ticket);
  assert.equal(wrongIssuer.status(), 409);
  assert.equal((await wrongIssuer.json()).code, 'PAIR_OFFER_INVALID');
  await a.page.getByText('对端凭据与当前配对信息不符或已过期', {exact: true}).waitFor();
  const paired = [];
  for (const [site, peer, role] of [[a, b, 'primary'], [b, a, 'standby']]) {
    const response = await confirm(site.page, peer.ticket);
    assert.equal(response.status(), 200);
    const rule = await response.json();
    assert.equal(rule.role, role);
    assert.equal(rule.rule_rev, 2);
    assert.equal(rule.write_epoch, 1);
    await site.page.locator('#dr-pairing').waitFor({state: 'hidden'});
    await site.page.locator('#dr-status').getByText(scopedName(rule.peer), {exact: true}).waitFor();
    paired.push({role, site: rule.local.site_id, peer: rule.peer.site_id, revision: rule.rule_rev, epoch: rule.write_epoch});
  }
  return {direction, widths: [1440, 390], rejected_own_ticket_http: wrongIssuer.status(), paired};
}

async function checkReplicationQueue(browser, origin, errors) {
  const env = process.env;
  const primary = await browser.newPage({viewport: {width: 1280, height: 900}});
  const standby = await browser.newPage({viewport: {width: 390, height: 844}});
  for (const page of [primary, standby]) {
    page.setDefaultTimeout(8000);
    page.on('pageerror', error => errors.push(error.message));
  }
  await connect(primary, origin, env.OBJECT_STORAGE_DR_BROWSER_TOKEN, env.OBJECT_STORAGE_BROWSER_BUCKET);
  await connect(standby, env.OBJECT_STORAGE_BROWSER_PEER_ORIGIN, env.OBJECT_STORAGE_BROWSER_PEER_TOKEN, env.OBJECT_STORAGE_BROWSER_PEER_BUCKET);
  const queue = page => page.locator('#dr-queue');
  const sequence = (page, seq) => queue(page).getByRole('button', {name: `#${seq}`, exact: true});
  for (const page of [primary, standby]) {
    await page.getByRole('button', {name: '跨站容灾'}).click();
    await sequence(page, 2).waitFor();
    assert.deepEqual(await queue(page).locator('tbody button').allTextContents(), ['#1', '#2']);
    await page.locator('#dr-status').getByText('最早待复制', {exact: true}).locator('xpath=following-sibling::dd[1]').filter({hasText: /^1$/}).waitFor();
  }
  const version = page => page.locator('#dr-queue-facts');
  await useKey(standby, sequence(standby, 2));
  await version(standby).getByText('删除标记', {exact: true}).waitFor();
  await version(standby).getByText('已核验，等待顺序提交', {exact: true}).waitFor();
  await version(standby).getByText('无', {exact: true}).waitFor();
  await sequence(standby, 1).press('Enter');
  await version(standby).getByText(`#8 · ${env.OBJECT_STORAGE_BROWSER_MISSING_SHA256}`, {exact: true}).waitFor();
  await version(standby).getByText(env.OBJECT_STORAGE_BROWSER_QUEUE_SHA256, {exact: true}).waitFor();
  assert.equal(await standby.locator('#dr-queue-version').evaluate(node => node === document.activeElement), true);
  assert.equal(await standby.evaluate(() => document.documentElement.scrollWidth), 390);
  assert.equal(await queue(standby).locator('.table-wrap').evaluate(node => node.scrollWidth <= node.clientWidth), true);
  await capture(standby, 'queued-version-missing-part-390');
  const crossSite = await standby.request.get(`${env.OBJECT_STORAGE_BROWSER_PEER_ORIGIN}/v1/buckets/${env.OBJECT_STORAGE_BROWSER_PEER_BUCKET}/replication/queue/1`, {
    headers: {Authorization: `Bearer ${env.OBJECT_STORAGE_DR_BROWSER_TOKEN}`},
  });
  assert.equal(crossSite.status(), 401);
  await useKey(primary, sequence(primary, 2));
  await version(primary).getByText('待发送 · 等待 #1', {exact: true}).waitFor();
  const retry = primary.getByRole('button', {name: '重试该版本', exact: true});
  assert.equal(await retry.isVisible(), false);
  await sequence(primary, 1).press('Enter');
  await version(primary).getByText(env.OBJECT_STORAGE_BROWSER_QUEUE_KEY, {exact: true}).waitFor();
  await version(primary).getByText(env.OBJECT_STORAGE_BROWSER_QUEUE_SHA256, {exact: true}).waitFor();
  await capture(primary, 'queued-version-retry-1280');
  const submitted = primary.waitForResponse(response => response.url().endsWith('/replication/retry') && response.request().method() === 'POST');
  await useKey(primary, retry);
  const response = await submitted;
  assert.equal(response.status(), 200);
  assert.deepEqual(response.request().postDataJSON(), {source_seq: 1});
  await queue(primary).getByText('暂无待复制版本', {exact: true}).waitFor();
  await primary.locator('#dr-status').getByText('复制处理水位', {exact: true}).locator('xpath=following-sibling::dd[1]').filter({hasText: /^2$/}).waitFor();
  return {widths: [1280, 390], queue: [1, 2], retried: 1, checkpoint: 2, missing_part: 8,
    missing_sha256: env.OBJECT_STORAGE_BROWSER_MISSING_SHA256, cross_site_status: crossSite.status()};
}

async function checkExerciseVersions(page, errors) {
  const env = process.env;
  const report = page.locator('#dr-reports tr').filter({hasText: '回切原主站'});
  await report.getByRole('cell', {name: '106', exact: true}).first().waitFor();
  await report.getByRole('button', {name: /^清单 #/}).press('Enter');
  await page.waitForFunction(() => document.activeElement?.id === 'dr-manifest-title');
  const next = page.getByRole('button', {name: '下一页', exact: true});
  await next.press('Enter');
  await page.locator('#dr-entries tr').first().getByRole('cell', {name: '51', exact: true}).waitFor();
  await next.press('Enter');
  const row = page.locator('#dr-entries tr').filter({has: page.getByRole('cell', {name: '106', exact: true})});
  const peerLink = row.getByRole('link', {name: '打开对端版本'});
  const destination = new URL(await peerLink.getAttribute('href'));
  assert.equal(destination.origin, env.OBJECT_STORAGE_BROWSER_PEER_ORIGIN);
  assert.equal(destination.search, '');
  assert.equal(new URLSearchParams(destination.hash.slice(1)).get('sequence'), '106');
  assert.equal(await peerLink.getAttribute('rel'), 'noopener noreferrer');
  await page.setViewportSize({width: 390, height: 844});
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await row.scrollIntoViewIfNeeded();
  assert(await peerLink.evaluate(link => link.getBoundingClientRect().right <= link.closest('.table-wrap').getBoundingClientRect().right + 1));
  await capture(page, 'failback-version-links-390');
  const opened = page.context().waitForEvent('page');
  await peerLink.press('Enter');
  const peer = await opened;
  await peer.setViewportSize({width: 390, height: 844});
  peer.on('pageerror', error => errors.push(error.message));
  await peer.getByLabel('访问令牌').waitFor();
  assert.equal(await peer.locator('#details').isVisible(), false);
  await peer.getByLabel('访问令牌').fill(env.OBJECT_STORAGE_BROWSER_PEER_TOKEN);
  await peer.getByRole('button', {name: '连接工作台'}).click();
  const details = current => current.locator('#object-detail');
  const versionID = current => details(current).getByText('版本 ID', {exact: true}).locator('xpath=following-sibling::dd[1]');
  await details(peer).getByText(env.OBJECT_STORAGE_BROWSER_VERSION_SHA256, {exact: true}).waitFor();
  assert.equal(await versionID(peer).textContent(), env.OBJECT_STORAGE_BROWSER_PEER_VERSION);
  await capture(peer, 'failback-peer-version-390');
  await row.getByRole('button', {name: '#' + env.OBJECT_STORAGE_BROWSER_LOCAL_VERSION}).press('Enter');
  await details(page).getByText(env.OBJECT_STORAGE_BROWSER_VERSION_SHA256, {exact: true}).waitFor();
  assert.equal(await versionID(page).textContent(), env.OBJECT_STORAGE_BROWSER_LOCAL_VERSION);
  await capture(page, 'failback-local-version-390');
  return {sequence: 106, sha256: env.OBJECT_STORAGE_BROWSER_VERSION_SHA256,
    local_version: Number(env.OBJECT_STORAGE_BROWSER_LOCAL_VERSION), peer_version: Number(env.OBJECT_STORAGE_BROWSER_PEER_VERSION)};
}

async function run() {
  const phase = process.argv[2];
  const expectedPoint = process.env.OBJECT_STORAGE_DR_BROWSER_POINT;
  const origin = process.env.OBJECT_STORAGE_DR_BROWSER_ORIGIN;
  assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/);
  const browser = await chromium.launch({headless: true, executablePath: process.env.OBJECT_STORAGE_BROWSER_EXECUTABLE, timeout: 15000});
  const errors = [];
  try {
    if (phase === 'pairing') {
      const result = await checkPairing(browser, origin, errors);
      assert.deepEqual(errors, []);
      console.log(JSON.stringify(result));
      return;
    }
    if (phase === 'queue') {
      const result = await checkReplicationQueue(browser, origin, errors);
      assert.deepEqual(errors, []);
      console.log(JSON.stringify(result));
      return;
    }
    const page = await browser.newPage({acceptDownloads: true, viewport: {width: 1280, height: 900}});
    page.setDefaultTimeout(8000);
    page.on('pageerror', (error) => errors.push(error.message));
    if (phase === 'integrity') {
      const result = await checkIntegrity(page, origin, expectedPoint);
      assert.deepEqual(errors, []);
      console.log(JSON.stringify(result));
      return;
    }
    if (phase === 'objects') {
      await connect(page, origin, process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN);
      const result = await checkObjects(browser, page, origin, errors);
      assert.deepEqual(errors, []);
      console.log(JSON.stringify(result));
      return;
    }
    await page.goto(origin, {timeout: 8000});
    await page.getByLabel('访问令牌').fill(process.env.OBJECT_STORAGE_DR_BROWSER_TOKEN);
    await page.getByRole('button', {name: '连接工作台'}).click();
    await page.getByRole('button', {name: '跨站容灾'}).click();
    try {
      await page.locator('#dr-point-status').getByText('#' + expectedPoint, {exact: true}).waitFor();
    } catch (error) {
      throw new Error(`Recovery point #${expectedPoint} did not open. ${errors.join(' ')}\n${await page.locator('main').innerText()}`, {cause: error});
    }
    const count = async () => page.locator('#dr-entries tr').count();
    const first = async () => page.locator('#dr-entries tr').first().locator('td').first().textContent();
    const last = async () => page.locator('#dr-entries tr').last().locator('td').first().textContent();
    const result = {phase, chrome_version: browser.version(), point: Number(expectedPoint)};
    if (phase === 'standby') {
      const pending = process.env.OBJECT_STORAGE_BROWSER_PENDING_POINT;
      const catalog = page.locator('#dr-point-rows');
      const pendingRow = catalog.locator('tr').filter({has: page.getByRole('button', {name: '#' + pending, exact: true})});
      await pendingRow.getByText('暂无校验', {exact: true}).waitFor();
      await useKey(page, pendingRow.getByRole('button'));
      await page.locator('#dr-point-status').getByText('#' + pending, {exact: true}).waitFor();
      assert.equal(await page.locator('#dr-restore').isVisible(), false);
      const verified = catalog.getByRole('button', {name: '#' + expectedPoint, exact: true});
      await useKey(page, verified);
      await page.locator('#dr-point-status').getByText('#' + expectedPoint, {exact: true}).waitFor();
      assert.equal(await verified.getAttribute('aria-current'), 'true');
      assert.match(await page.locator('#dr-point-status').textContent(), /所选站点.*south-one/);
      assert.equal(await count(), 50);
      assert.equal(await first(), '1');
      assert.equal(await last(), '50');
      await page.locator('#dr-more').click();
      await page.locator('#dr-entries tr').last().getByText('100', {exact: true}).waitFor();
      assert.equal(await count(), 50);
      assert.equal(await first(), '51');
      assert.equal(await last(), '100');
      await page.locator('#dr-known-high').fill('104');
      const preview = page.getByRole('button', {name: '预览所选恢复点的切换'});
      const [previewResponse] = await Promise.all([
        page.waitForResponse(response => response.url().includes(`/recovery-points/${expectedPoint}/preview`)),
        useKey(page, preview),
      ]);
      assert.equal(previewResponse.status(), 200);
      const receipt = await previewResponse.json();
      assert.equal(receipt.point.recovery_point_id, Number(expectedPoint));
      assert.equal(receipt.point.checkpoint_seq, 100);
      assert.equal(receipt.rule.local.site_id, 'south-one');
      await page.locator('#dr-preview-result').getByText('只读演练', {exact: true}).waitFor();
      assert.match(await page.locator('#dr-preview-result').textContent(), /101–104/);
      assert.match(await page.locator('#dr-preview-result').textContent(), /隔离依据尚未核验/);
      assert.match(await page.locator('#dr-preview-result').textContent(), /north-one.*south-one/);
      const versionAt = row => row.getByRole('button', {name: /^#\d+$/}).textContent();
      const entries = page.locator('#dr-entries tr');
      const versionRange = [await versionAt(entries.first()), await versionAt(entries.last())];
      for (const version of versionRange) assert.match(version, /^#\d+$/);
      assert.equal(await page.getByRole('button', {name: '提升为主站'}).count(), 0);
      const [download] = await Promise.all([
        page.waitForEvent('download'), page.getByRole('button', {name: '下载此页试恢复包'}).click(),
      ]);
      const bytes = readFileSync(await download.path());
      assert.match(download.suggestedFilename(), /recovery-\d+-50\.zip/);
      assert.equal(bytes.readUInt32LE(0), 0x04034b50);
      result.local_versions = [1, 100];
      result.pending_point = Number(pending);
      result.last_page_source_sequences = [51, 100];
      result.last_page_version_ids = versionRange.map(version => Number(version.slice(1)));
      result.selected_site = receipt.rule.local.site_id;
      result.manifest_sha256 = receipt.point.manifest_hash;
      result.known_source_sequence = 104;
      result.gap_range = [101, 104];
      result.only_read_only_drill = true;
      result.download_bytes = bytes.length;
      result.download_sha256 = createHash('sha256').update(bytes).digest('hex');
      await capture(page, 'verified-recovery-preview-1280');
      await page.setViewportSize({width: 390, height: 844});
      await useKey(page, pendingRow.getByRole('button'));
      await page.locator('#dr-point-status').getByText('#' + pending, {exact: true}).waitFor();
      await useKey(page, verified);
      await page.locator('#dr-point-status').getByText('#' + expectedPoint, {exact: true}).waitFor();
      assert.equal(await verified.getAttribute('aria-current'), 'true');
      await useKey(page, preview);
      await page.locator('#dr-preview-result').getByText('只读演练', {exact: true}).waitFor();
      assert.match(await page.locator('#dr-preview-result').textContent(), /101–104/);
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      await capture(page, 'verified-recovery-preview-390');
      if (process.env.OBJECT_STORAGE_BROWSER_EVIDENCE) {
        await page.locator('#dr-manifest').screenshot({path: join(process.env.OBJECT_STORAGE_BROWSER_EVIDENCE, 'verified-recovery-versions-390.png')});
      }
      result.mobile_width = 390;
    } else if (phase === 'exercise-versions') {
      Object.assign(result, await checkExerciseVersions(page, errors));
    } else {
      assert.equal(phase, 'returned');
      const records = page.locator('#dr-reports');
      await records.getByRole('cell', {name: '101–104', exact: true}).waitFor();
      assert.equal(await records.locator('tr').count(), 4);
      const catchUp = records.locator('tr').filter({hasText: '复制追平'});
      assert.equal(await catchUp.getByRole('cell', {name: '106', exact: true}).count(), 2);
      await catchUp.getByRole('cell', {name: /^\d+ ms$/}).waitFor();
      const times = await records.locator('tr td:nth-child(8)').allTextContents();
      assert.deepEqual(times, [...times].sort().reverse());
      assert.match(await page.locator('#dr-status').textContent(), /已记录的缺口101–104/);
      assert.match(await page.locator('#dr-status').textContent(), /写入代际3/);
      assert.match(await page.locator('#dr-status').textContent(), /复制处理水位107/);
      assert.match(await page.locator('#dr-status').textContent(), /最后无缺口水位100/);
      result.exercise_rows = await records.locator('tr').allTextContents();
      result.epoch = 3;
      result.checkpoint = 107;
      await capture(page, 'failback-report-1280');
    }
    assert.deepEqual(errors, []);
    console.log(JSON.stringify(result));
  } finally {
    await browser.close();
  }
}

run().catch((error) => {
  console.error(error.stack);
  process.exitCode = 1;
});
