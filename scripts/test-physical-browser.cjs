'use strict';
const assert = require('node:assert/strict');
const {chromium} = require(process.env.OBJECT_STORAGE_PLAYWRIGHT_MODULE || 'playwright');
const env = process.env;

async function login(browser,width,token) {
  const page = await browser.newPage({viewport:{width,height:900}});
  await page.goto(env.OBJECT_STORAGE_TEST_URL);
  await page.getByLabel('访问令牌').fill(token);
  await page.getByRole('button',{name:'连接工作台'}).click();
  await page.getByLabel('当前存储桶').selectOption(env.PHYSICAL_BUCKET);
  await page.getByRole('button',{name:'存储池与恢复'}).click();
  return page;
}

async function run() {
  const browser = await chromium.launch({executablePath:env.OBJECT_STORAGE_BROWSER_EXECUTABLE});
  try {
    for (const width of [1440,390]) {
      const admin = await login(browser,width,env.PHYSICAL_ADMIN);
      const bill = admin.locator('#physical-bill');
      await bill.getByLabel('统计前缀').fill('recovered/');
      await bill.getByRole('button').click();
      await admin.locator('#physical-rows').getByText('灾备副本').first().waitFor();
      assert.equal(await admin.locator('#physical-rows tr').count(),4);
      const move=admin.locator('#physical-move');
      await move.getByLabel('目标池').fill('physical-cold');
      await move.getByLabel('指定版本').fill(env.PHYSICAL_VERSION);
      await move.getByRole('button',{name:'预演迁移'}).click();
      await admin.getByText('可迁移',{exact:true}).waitFor();
      await move.getByRole('button',{name:'创建迁移作业'}).click();
      await admin.locator('#physical-summary').getByText(/迁移作业 #/).waitFor();
      await admin.getByRole('button',{name:'执行或重试迁移'}).click();
      await admin.getByText('已校验并切换',{exact:true}).waitFor();
      const writer=await login(browser,width,env.PHYSICAL_WRITER);
      assert.equal(await writer.getByRole('button',{name:'批准恢复'}).count(),0);
      const form=writer.locator('#prefix-plan');
      await form.getByLabel('源前缀').fill('archive/');
      await form.getByLabel('新前缀').fill('web-'+width+'/');
      await form.getByLabel('快照时刻',{exact:false}).fill(env.PHYSICAL_SNAPSHOT);
      await form.getByLabel('指定历史版本').fill(env.PHYSICAL_VERSION);
      await form.getByRole('button',{name:'预览恢复目录'}).click();
      await writer.locator('#physical-rows').getByText('archive/data0',{exact:true}).waitFor();
      await form.getByRole('button',{name:'申请恢复'}).click();
      await writer.locator('#physical-summary').getByText(/待批准/).waitFor();
      const id=await writer.getByLabel('恢复申请编号').inputValue();
      await admin.getByLabel('恢复申请编号').fill(id);
      await admin.getByRole('button',{name:'批准恢复'}).click();
      await admin.locator('#physical-summary').getByText(/已批准/).waitFor();
      await writer.getByRole('button',{name:'执行或重试恢复'}).click();
      await writer.locator('#physical-rows').getByText('已恢复',{exact:true}).waitFor();
      const digest=await writer.locator('#physical-rows td').last().textContent();
      assert.match(digest,/^[0-9a-f]{64}$/);
      const overflow=await writer.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth);
      assert.equal(overflow,false,'page must fit the viewport');
      console.log(JSON.stringify({width,job:id,digest,verified:true,browser:browser.version()}));
      await writer.close();
      await admin.close();
    }
  } finally {await browser.close()}
}
run().catch(e=>{console.error(e);process.exitCode=1});
