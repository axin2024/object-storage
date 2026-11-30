'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {chromium} = require(process.env.OBJECT_STORAGE_PLAYWRIGHT_MODULE || 'playwright');
const evidence = process.env.OBJECT_STORAGE_TIER_EVIDENCE;

async function screenshot(page, filename) {
  if (!evidence) return;
  fs.mkdirSync(evidence, {recursive: true});
  await page.screenshot({path: path.join(evidence, filename), fullPage: true});
}

async function signIn(page, token) {
  await page.goto(process.env.OBJECT_STORAGE_TEST_URL);
  await page.getByLabel('访问令牌').fill(token);
  await page.getByRole('button', {name: '连接工作台'}).click();
  await page.getByLabel('当前存储桶').selectOption(process.env.OBJECT_STORAGE_TIER_BUCKET);
}

async function run() {
  const browser = await chromium.launch({executablePath: process.env.OBJECT_STORAGE_BROWSER_EXECUTABLE});
  try {
    const admin = await browser.newPage({viewport: {width: 1366, height: 850}});
    await signIn(admin, process.env.OBJECT_STORAGE_TIER_ADMIN);
    await admin.getByRole('button', {name: '分层与费用'}).click();
    await admin.getByText('层级迁移 #', {exact: false}).waitFor();
    await admin.getByLabel('策略匹配路径').fill('records/');
    await admin.getByLabel('标签名', {exact: true}).fill('archive');
    await admin.getByLabel('标签值', {exact: true}).fill('yes');
    await admin.getByRole('button', {name: '预览影响'}).click();
    await admin.getByText('预计迁移 0 个版本', {exact: false}).waitFor();
    await admin.getByText('无法验证等效归档保护', {exact: true}).waitFor();
    await screenshot(admin, 'tier-policy-1366.png');
    await admin.getByRole('button', {name: '查询费用'}).click();
    await admin.getByText('north-one · ' + process.env.OBJECT_STORAGE_TIER_BUCKET, {exact: false}).waitFor();
    await screenshot(admin, 'tier-costs-1366.png');
    await admin.close();

    const reader = await browser.newPage({viewport: {width: 390, height: 844}, isMobile: true, hasTouch: true});
    await signIn(reader, process.env.OBJECT_STORAGE_TIER_READER);
    assert.equal(await reader.getByRole('button', {name: '分层与费用'}).count(), 0);
    await reader.getByRole('button', {name: 'records/old.dat', exact: true}).click();
    await reader.getByText('冷层 · 需恢复', {exact: true}).waitFor();
    assert.equal(await reader.getByRole('button', {name: '下载此版本'}).count(), 0);
    await reader.getByLabel('可读窗口（分钟）').fill('1');
    await reader.getByRole('button', {name: '发起冷层恢复'}).click();
    await reader.getByText('冷层 · 待执行', {exact: false}).waitFor();
    await screenshot(reader, 'tier-restore-390.png');
    console.log(JSON.stringify({browser: browser.version(), widths: [1366, 390], preview: 'protected_skip', restore: 'pending'}));
  } finally {
    await browser.close();
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; });
