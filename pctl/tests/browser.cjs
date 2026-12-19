// Optional end-to-end test. Run via ./z.py test test_pctl_browser after installing both packages.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { mkdtempSync, mkdirSync, rmSync } = require('node:fs');
const { join, resolve } = require('node:path');
const { tmpdir } = require('node:os');
const { createServer } = require('node:net');
const { chromium } = require('playwright');

const home = mkdtempSync(join(tmpdir(), 'pctl-browser-'));
const env = {...process.env, PCTL_HOME: home, PCTL_CORE_DIR: resolve('output/bin')};
const binary = resolve('output/bin/pctl');
const shots = process.env.PCTL_SCREENSHOTS;
if (shots) mkdirSync(shots, {recursive:true});

function pctl(...args) {
  return JSON.parse(execFileSync(binary, ['--json', ...args], {env, encoding:'utf8'})).data;
}

async function port() {
  const server = createServer();
  return new Promise((accept,reject) => {
    server.on('error',reject);
    server.listen(0,'127.0.0.1', () => {
      const bound = server.address().port;
      server.close(() => accept(bound));
    });
  });
}

async function verifyFallback(browser, url) {
  const page = await browser.newPage({locale:'fr-FR'});
  try {
    await page.addInitScript(() => {
      Object.defineProperty(window, 'localStorage', {get() { throw new DOMException('Storage disabled'); }});
    });
    await page.route('**/api/v1/version', route => route.fulfill({status:503}));
    await page.goto(url);
    await page.getByText('Cannot load cluster status').waitFor();
    assert.equal(await page.locator('html').getAttribute('lang'), 'en');
    await page.getByRole('combobox', {name:'Language'}).selectOption('zh-CN');
    await page.getByText('管理接口响应异常 (HTTP 503)').waitFor();
    await page.unroute('**/api/v1/version');
    await page.getByRole('button', {name:'重试'}).click();
    await page.getByText('还没有集群').waitFor();
    await page.reload();
    await page.getByText('No clusters yet').waitFor();
  } finally {
    await page.close();
  }
}

async function verify(page) {
  const errors = [];
  page.on('pageerror', e => { errors.push(e.message); console.error(e); });
  page.on('response', async response => {
    if (response.status() >= 400) console.error(response.status(), response.url(), await response.text());
  });
  page.setDefaultTimeout(20000);
  const shot = async name => {
    if (!shots) return;
    if (['draft','running','logs','list'].includes(name)) {
      await page.locator('#toast').waitFor({state:'hidden'});
    }
    await page.screenshot({path:join(shots, name + '.png'), fullPage:true});
  };
  const button = (name, root = page) => root.getByRole('button', {name,exact:true});
  const status = state => page.locator('h1 .badge').filter({hasText:state})
    .waitFor({timeout:['运行中','Running'].includes(state) ? 90000 : 20000});
  const language = async locale => {
    const url = page.url();
    await page.locator('#language').selectOption(locale);
    assert.equal(await page.locator('html').getAttribute('lang'), locale);
    assert.equal(page.url(), url);
  };
  const checkMobile = async () => {
    for (const width of [320,390]) {
      await page.setViewportSize({width,height:844});
      const overflow = await page.evaluate(() =>
        [...document.querySelectorAll('body, nav, .table-wrap, td .actions')].filter(el =>
          el.scrollWidth > el.clientWidth).map(el => el.className || el.tagName));
      assert.deepEqual(overflow, [], `Overflow at ${width}px: ${overflow}`);
    }
  };
  const modal = page.locator('#modal');
  const row = id => page.locator('tr[data-key]').filter({hasText:id});
  async function confirm(name) {
    await modal.waitFor();
    if (name) {
      assert(await button('确认操作',modal).isDisabled());
      await modal.locator('[name="confirm"]').fill(name);
    }
    await button('确认操作',modal).click();
    await modal.waitFor({state:'hidden'});
  }
  const {url} = pctl('web','start','--listen','127.0.0.1:' + await port());
  try {
    await verifyFallback(page.context().browser(), url);
    await page.goto(url);
    await page.getByText('还没有集群').waitFor();
    assert.equal(await page.title(), '集群管理 · Pain');
    assert.equal(await page.locator('.brand').innerText(), 'Pain');
    assert.equal(await page.getByRole('combobox', {name:'语言'}).inputValue(), 'zh-CN');
    assert(await page.locator('.brand img').evaluate(async img => { await img.decode(); return img.naturalWidth > 0; }));
    const [en, zh] = await page.evaluate(async () => {
      const schema = obj => Object.fromEntries(Object.entries(obj).map(([key, value]) =>
        [key, typeof value === 'object' ? schema(value) : typeof value]));
      return [schema((await import('/en.js')).default), schema((await import('/zh-CN.js')).default)];
    });
    assert.deepEqual(en, zh);
    await shot('empty');
    await language('en');
    await page.reload();
    await page.getByText('No clusters yet').waitFor();
    assert.equal(await page.title(), 'Cluster management · Pain');
    await shot('empty-en');
    await button('System information').click();
    await modal.getByText(/Login is disabled/).waitFor();
    await button('OK',modal).click();
    await button('Create cluster').click();
    const name = modal.locator('[name=name]');
    await name.fill('bad name');
    await button('Save configuration',modal).click();
    assert.match(await name.evaluate(input => input.validationMessage), /Use letters/);
    await name.fill('dev');
    await modal.getByText('Advanced settings').click();
    await modal.locator('input[name=host]').fill('127.invalid');
    await button('Save configuration',modal).click();
    await modal.getByText(/Enter a local IPv4/).waitFor();
    await shot('create-en');
    await button('Cancel',modal).click();
    await language('zh-CN');
    await button('创建集群').click();
    await modal.locator('input[name=name]').fill('dev');
    await modal.getByText('高级配置').click();
    await modal.locator('input[name=host]').fill('127.invalid');
    await button('保存配置',modal).click();
    await modal.getByText(/请输入本机的 IPv4/).waitFor();
    await modal.locator('input[name=host]').fill('127.0.0.1');
    await modal.locator('input[name="asura-1"]').fill('8888');
    await modal.locator('input[name="asura-2"]').fill('8888');
    await button('保存配置',modal).click();
    await modal.getByText(/不能使用同一个端口/).waitFor();
    await modal.locator('input[name="asura-1"]').clear();
    await modal.locator('input[name="asura-2"]').clear();
    assert.equal(pctl('cluster','list').clusters.length, 0);
    await button('取消',modal).click();
    await button('创建集群').click();
    await modal.locator('input[name=name]').fill('dev');
    await modal.getByText('高级配置').click();
    await modal.locator('input[name=host]').fill('127.0.0.1');
    assert.equal(await modal.locator('#summary').textContent(), '1 Yama (RS) · 3 Asura (MS) · 1 Oni (CS)');
    await shot('create');
    await button('保存配置',modal).click();
    await status('待部署');
    assert.equal(pctl('cluster','show','dev').active,0);
    await button('启动参数', row('asura-2')).click();
    await modal.getByText(/--common_cluster_rs_address=file:/).waitFor();
    await button('知道了', modal).click();
    await button('编辑配置').click();
    await modal.getByText('高级配置').click();
    assert.equal(await modal.locator('[name="asuras"]').inputValue(), '3');
    assert.equal(await modal.locator('[name="tracing"]').isChecked(), false);
    await button('保存配置', modal).click();
    await modal.waitFor({state:'hidden'});
    await shot('draft');
    await language('en');
    await status('Draft');
    await shot('draft-en');
    await language('zh-CN');
    await button('部署并启动').click();
    await status('部署中');
    await shot('deploy');
    await language('en');
    await page.locator('.progress').getByText('Check addresses and ports').waitFor();
    assert.doesNotMatch(await page.locator('.progress').innerText(), /\p{Script=Han}/u);
    await shot('deploy-en');
    await page.reload();
    await status('Running');
    assert.equal(await page.title(), 'dev · Pain');
    await button('Create pool').click();
    await modal.getByText('12 partitions · 36 replicas').waitFor();
    await modal.getByText('Custom path split keys').click();
    await modal.locator('textarea').fill('/m');
    await modal.getByText('2 partitions · 6 replicas').waitFor();
    await shot('pool-create-en');
    await button('Cancel',modal).click();
    await language('zh-CN');
    await status('运行中');
    assert.equal(await page.locator('tr[data-key]').count(),5);
    await page.getByText(/集群已初始化/).waitFor();
    assert.equal(await page.locator('small.heartbeat').count(), 4);
    await button('创建 Pool').click();
    await modal.locator('input[name=name]').fill('streams');
    await modal.getByText('12 个分片 · 36 个副本').waitFor();
    await shot('pool-create');
    await button('创建 Pool', modal).click();
    await page.locator('.pool-row').getByText('已就绪').waitFor({timeout:90000});
    await button('查看分片').click();
    await modal.getByText('12 个分片，每片 3 副本').waitFor();
    assert.equal(await modal.locator('dt').count(),12);
    assert.equal(await modal.locator('dd span').filter({hasText:'Leader'}).count(),12);
    await shot('partitions');
    await button('知道了',modal).click();
    await shot('running');
    await button('重启', row('yama-1')).click();
    await modal.getByText(/丢失成员和全部 Pool 路由/).waitFor();
    assert(await button('确认操作',modal).isDisabled());
    await button('取消',modal).click();
    await button('日志',row('yama-1')).click();
    await page.waitForFunction(() => document.querySelector('#output')?.textContent.includes('registered node'));
    await button('暂停刷新').click();
    await page.locator('#filter').fill('registered node');
    assert.equal((await page.locator('#output').textContent()).split('\n').length, 4);
    await shot('logs');
    await button('标准输出').click();
    await page.keyboard.press('Escape');
    await page.locator('#drawer').waitFor({state:'hidden'});
    await page.locator('#role').selectOption('asura');
    assert.equal(await page.locator('tr[data-key]:visible').count(),3);
    await page.locator('#query').fill('asura-2');
    assert.equal(await page.locator('tr[data-key]:visible').count(),1);
    await language('en');
    assert.equal(await page.getByRole('searchbox').inputValue(), 'asura-2');
    assert.equal(await page.getByRole('combobox', {name:'Filter by role'}).inputValue(), 'asura');
    assert.equal(await page.locator('tr[data-key]:visible').count(),1);
    assert.doesNotMatch(await page.locator('main').innerText(), /\p{Script=Han}/u);
    await button('View partitions').click();
    await modal.getByText('12 partitions · 3 replicas per partition').waitFor();
    await shot('partitions-en');
    await button('OK',modal).click();
    await button('Logs',row('asura-2')).click();
    await button('Pause refresh').click();
    await page.getByRole('searchbox', {name:'Filter logs'}).fill('no-such-line-123');
    await page.getByText('No matching log lines').waitFor();
    await shot('logs-en');
    await button('Resume refresh').click();
    await button('Close',page.locator('#drawer')).click();
    await page.locator('#query').fill('');
    await page.locator('#role').selectOption('');
    await shot('running-en');
    await button('Restart',row('yama-1')).click();
    await modal.getByText(/yama-1 in dev will erase membership and all pool routes/).waitFor();
    assert(await button('Confirm',modal).isDisabled());
    await button('Cancel',modal).click();
    await language('zh-CN');
    await button('停止', row('asura-2')).click();
    await confirm();
    await status('部分运行');
    await button('停止', row('asura-3')).click();
    await modal.getByText(/多数派/).waitFor();
    assert(await button('确认操作',modal).isDisabled());
    await shot('confirm');
    await button('取消',modal).click();
    await language('en');
    await button('Stop',row('asura-3')).click();
    await modal.getByText(/12 partitions will lose Raft quorum/).waitFor();
    await shot('confirm-en');
    await button('Cancel',modal).click();
    await language('zh-CN');
    await button('启动', row('asura-2')).click();
    await status('运行中');
    await button('重启', row('oni-1')).click();
    await modal.getByText(/内存数据/).waitFor();
    await confirm('oni-1');
    await page.waitForFunction(() => document.querySelector('#toast')?.textContent.includes('重启完成'));
    await page.getByText('全部集群').click();
    await page.locator('.cluster-name').waitFor();
    await page.locator('summary[aria-label=更多操作]').click();
    await button('复制配置').click();
    const copyName = 'payments-staging-east-1-replication-drill-202612'; // 48 characters
    await modal.locator('input[name=name]').fill(copyName);
    await button('创建副本',modal).click();
    await status('待部署');
    await language('en');
    await checkMobile();
    await shot('mobile-draft-en');
    await page.locator('.page-title summary').click();
    await button('Delete cluster').click();
    await modal.getByText(/permanently delete all configuration, data and logs/).waitFor();
    assert(await button('Confirm',modal).isDisabled());
    await button('Cancel',modal).click();
    await page.setViewportSize({width:1360,height:900});
    await language('zh-CN');
    await page.getByText('全部集群').click();
    await page.locator('.cluster-name').nth(1).waitFor();
    await shot('list');
    await language('en');
    await shot('list-en');
    await checkMobile();
    await shot('mobile-list-en');
    await language('zh-CN');
    await checkMobile();
    await shot('mobile-list');
    await page.locator('.cluster-name').filter({hasText:'dev'}).click();
    await status('运行中');
    await checkMobile();
    await shot('mobile');
    await language('en');
    await checkMobile();
    await shot('mobile-en');
    await button('Stop cluster').click();
    await modal.getByText(/5 active processes in dev/).waitFor();
    await button('Cancel',modal).click();
    await language('zh-CN');
    await page.setViewportSize({width:1360,height:900});
    await button('停止集群').click();
    await confirm('dev');
    await status('已停止');
    await page.locator('.page-title summary').click();
    await button('删除集群').click();
    await confirm('dev');
    await page.getByText('集群列表',{exact:false}).first().waitFor();
    assert.deepEqual(pctl('cluster','list').clusters.map(c => c.name),[copyName]);
    assert.deepEqual(errors,[]);
    console.log('Browser lifecycle passed.');
  } catch (e) {
    await shot('failure');
    console.error((await page.locator('body').innerText()).slice(0,1800));
    throw e;
  }
}

(async () => {
  let browser;
  try {
    const options = { headless:true };
    if (process.env.PCTL_BROWSER_EXECUTABLE) options.executablePath = process.env.PCTL_BROWSER_EXECUTABLE;
    if (process.env.PCTL_BUNDLED_CHROMIUM) {
      const bundled = require('@sparticuz/chromium').default;
      options.executablePath = await bundled.executablePath();
    }
    browser = await chromium.launch(options);
    await verify(await browser.newPage({viewport:{width:1360,height:900},locale:'zh-CN'}));
  } finally {
    if (browser) await browser.close();
    pctl('web','stop');
    for (const c of pctl('cluster','list').clusters) {
      if (c.active) pctl('cluster','stop',c.name,'--confirm',c.name);
    }
    rmSync(home,{recursive:true,force:true});
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
