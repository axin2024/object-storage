const assert = require('node:assert/strict');
const {createHash} = require('node:crypto');
const {readFileSync} = require('node:fs');
const {chromium} = require(process.env.OBJECT_STORAGE_PLAYWRIGHT_MODULE || 'playwright');

async function run() {
  const phase = process.argv[2];
  const expectedPoint = process.env.OBJECT_STORAGE_DR_BROWSER_POINT;
  const origin = process.env.OBJECT_STORAGE_DR_BROWSER_ORIGIN;
  assert.match(origin, /^http:\/\/127\.0\.0\.1:\d+$/);
  const browser = await chromium.launch({headless: true, executablePath: process.env.OBJECT_STORAGE_BROWSER_EXECUTABLE, timeout: 15000});
  const errors = [];
  try {
    const page = await browser.newPage({acceptDownloads: true, viewport: {width: 1280, height: 900}});
    page.setDefaultTimeout(8000);
    page.on('pageerror', (error) => errors.push(error.message));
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
      assert.equal(await count(), 50);
      assert.equal(await first(), '1');
      assert.equal(await last(), '50');
      await page.locator('#dr-more').click();
      await page.locator('#dr-entries tr').last().getByText('100', {exact: true}).waitFor();
      assert.equal(await count(), 50);
      assert.equal(await first(), '51');
      assert.equal(await last(), '100');
      await page.locator('#dr-known-high').fill('104');
      await page.getByRole('button', {name: '预览所选恢复点的切换'}).click();
      await page.locator('#dr-preview-result').getByText('只读演练', {exact: true}).waitFor();
      assert.match(await page.locator('#dr-preview-result').textContent(), /101–104/);
      assert.equal(await page.getByRole('button', {name: '提升为主站'}).count(), 0);
      const [download] = await Promise.all([
        page.waitForEvent('download'), page.getByRole('button', {name: '下载此页试恢复包'}).click(),
      ]);
      const bytes = readFileSync(await download.path());
      assert.match(download.suggestedFilename(), /recovery-\d+-50\.zip/);
      assert.equal(bytes.readUInt32LE(0), 0x04034b50);
      result.local_versions = [1, 100];
      result.last_page_versions = [51, 100];
      result.known_source_sequence = 104;
      result.gap_range = [101, 104];
      result.only_read_only_drill = true;
      result.download_bytes = bytes.length;
      result.download_sha256 = createHash('sha256').update(bytes).digest('hex');
      await page.setViewportSize({width: 390, height: 844});
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
      result.mobile_width = 390;
    } else {
      assert.equal(phase, 'returned');
      const records = page.locator('#dr-reports');
      await records.getByRole('cell', {name: '101–104', exact: true}).waitFor();
      assert.equal(await records.locator('tr').count(), 3);
      assert.match(await page.locator('#dr-status').textContent(), /已记录的缺口101–104/);
      assert.match(await page.locator('#dr-status').textContent(), /写入代际3/);
      assert.match(await page.locator('#dr-status').textContent(), /复制处理水位107/);
      assert.match(await page.locator('#dr-status').textContent(), /最后无缺口水位100/);
      result.exercise_rows = await records.locator('tr').allTextContents();
      result.epoch = 3;
      result.checkpoint = 107;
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
