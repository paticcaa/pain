// Optional end-to-end test. Run via ./z.py test test_pctl_browser after installing both packages.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { mkdtempSync, mkdirSync, rmSync, writeFileSync } = require('node:fs');
const { basename, join, resolve } = require('node:path');
const { tmpdir } = require('node:os');
const { createServer, isIPv4 } = require('node:net');
const { chromium } = require('playwright');

const home = mkdtempSync(join(tmpdir(), 'pctl-browser-'));
const env = {...process.env, PCTL_HOME: home, PCTL_CORE_DIR: resolve('output/bin')};
const binary = resolve('output/bin/pctl');
const workers = [];
const shots = process.env.PCTL_SCREENSHOTS;
if (shots) mkdirSync(shots, {recursive:true});

function pctl(...args) {
  return JSON.parse(execFileSync(binary, ['--json', ...args], {env, encoding:'utf8'})).data;
}

async function port(host = '127.0.0.1') {
  const server = createServer();
  return new Promise((accept,reject) => {
    server.on('error',reject);
    server.listen(0,host, () => {
      const bound = server.address().port;
      server.close(() => accept(bound));
    });
  });
}

function coreArchive() {
  if (process.env.PCTL_BROWSER_PACKAGE) return resolve(process.env.PCTL_BROWSER_PACKAGE);
  const path = join(home,'pain-browser.tar.gz');
  writeFileSync(join(home,'pain-core.json'), JSON.stringify({version:'0.2.0-browser',management_api:3}));
  execFileSync('tar',['-I','gzip -1','-cf',path,'-C',home,'pain-core.json',
    '-C',env.PCTL_CORE_DIR,'yama','asura','oni','sad']);
  return path;
}

// Use the first pctl as the console. The other two can be bootstrapped
// during deploy and expansion. All three homes must be dedicated to this test.
async function topology() {
  if (process.env.PCTL_BROWSER_NODES) {
    const nodes = process.env.PCTL_BROWSER_NODES.split(',').map(address => {
      const [host,port] = address.split(':');
      assert(isIPv4(host) && /^\d+$/.test(port) && Number(port) >= 1024 && Number(port) <= 65535);
      return {host,port};
    });
    assert.equal(nodes.length,3);
    const {host,port} = nodes[0];
    nodes[0] = {host};
    const names = process.env.PCTL_BROWSER_HOSTS?.split(',');
    if (names) {
      assert.equal(names.length,3);
      nodes.forEach((node,index) => { node.name = names[index]; });
    }
    return {url:`http://${host}:${port}`,nodes};
  }
  const {url} = pctl('web','start','--listen','127.0.0.1:' + await port());
  const nodes = [{host:'127.0.0.1'}];
  for (const host of ['127.0.0.2','127.0.0.3']) {
    const worker = ['--home',join(home,host),'--core-dir',join(home,'missing'),'web'];
    const listen = String(await port(host));
    pctl(...worker,'start','--listen',host + ':' + listen);
    workers.push(worker);
    nodes.push({host,port:listen});
  }
  return {url,nodes};
}

function sdk(cluster, create) {
  if (!process.env.PCTL_BROWSER_NODES) return;
  const output = execFileSync(resolve('bazel-bin/src/examples/pain_demo/pain_demo'),[
    '--pain_demo_filesystem',cluster.endpoint,'--pain_demo_pool','streams','--pain_demo_path','/before-expansion',
    '--pain_demo_create=' + create,'--base_tracer_otlp_http_exporter_enable=false'
  ], {cwd:home,encoding:'utf8',timeout:45000,stdio:'pipe'});
  assert.match(output,/opened streams \/before-expansion/);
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
  const requests = new Set();
  page.on('request', req => requests.add(req));
  page.on('requestfinished', req => requests.delete(req));
  page.on('requestfailed', req => {
    requests.delete(req);
    if (req.failure()?.errorText !== 'net::ERR_ABORTED') console.error(req.url(),req.failure());
  });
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
        [...document.querySelectorAll('body, nav, .table-wrap, td .actions, #modal[open] .dialog-body')].filter(el =>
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
  const {url,nodes:[first,second,third]} = await topology();
  const clusters = async (suffix = '') => {
    const response = await page.request.get(url + '/api/v1/clusters' + suffix);
    assert(response.ok(),await response.text());
    return (await response.json()).data;
  };
  async function machine(node, add = false) {
    if (add) await button('添加机器',modal).click();
    await modal.locator('select.mode').last().selectOption(node.port ? 'remote' : 'local');
    await modal.locator('input[name=host]').last().fill(node.name || node.host);
    if (node.port) await modal.locator('input[name=pctl_port]').last().fill(node.port);
  }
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
    await button('Next',modal).click();
    assert.match(await name.evaluate(input => input.validationMessage), /Use letters/);
    await name.fill('dev');
    await modal.locator('input[name=host]').fill('127.invalid');
    await button('Next',modal).click();
    await modal.getByText(/Enter a machine IPv4/).waitFor();
    await shot('create-en');
    await button('Cancel',modal).click();
    await language('zh-CN');
    await button('创建集群').click();
    await modal.locator('input[name=name]').fill('dev');
    await modal.locator('input[name=host]').fill('127.invalid');
    await button('下一步',modal).click();
    await modal.getByText(/请输入机器的 IPv4/).waitFor();
    await machine(first);
    await machine(second,true);
    await modal.locator('input[name=host]').last().fill(first.name || first.host);
    await button('下一步',modal).click();
    await modal.getByText(/已在列表中/).waitFor();
    await modal.locator('input[name=host]').last().fill(second.name || second.host);
    await button('下一步',modal).click();
    await modal.locator('#roles-step').waitFor();
    await button('另存为模板',modal).click();
    await modal.locator('#template-name').fill('双机部署');
    await modal.locator('#template-name').press('Enter');
    await modal.getByText('模板已保存').waitFor();
    await modal.locator('#template').selectOption('1');
    assert.equal(await modal.locator('#summary').textContent(), '1 Yama (RS) · 1 Asura (MS) · 1 Oni (CS)');
    await modal.locator('#template').selectOption('2');
    assert.equal(await modal.locator('#summary').textContent(), '1 Yama (RS) · 3 Asura (MS) · 2 Oni (CS)');
    await shot('roles');
    await checkMobile();
    await shot('mobile-roles');
    await page.setViewportSize({width:1360,height:900});
    await modal.locator('input[name="asura-1"]').fill('8888');
    await modal.locator('input[name="asura-2"]').fill('8888');
    await button('保存配置',modal).click();
    await modal.getByText(/不能使用同一个端口/).waitFor();
    await modal.locator('input[name="asura-1"]').clear();
    await modal.locator('input[name="asura-2"]').clear();
    assert(await modal.locator('.alert').isHidden());
    assert.equal((await clusters()).clusters.length, 0);
    await button('取消',modal).click();
    await button('创建集群').click();
    await modal.locator('input[name=name]').fill('dev');
    await machine(first);
    const archive = coreArchive();
    await modal.locator('#archive').setInputFiles(archive);
    await modal.getByText(basename(archive) + ' 已上传并选中').waitFor({timeout:120000});
    const selectedPackage = await modal.locator('#package').inputValue();
    assert.equal(selectedPackage,execFileSync('sha256sum',[archive],{encoding:'utf8'}).slice(0,64));
    await shot('create');
    await modal.locator('#archive').setInputFiles({name:'invalid.zip',mimeType:'application/zip',buffer:Buffer.from('invalid')});
    await modal.getByText(/上传失败/).waitFor();
    assert.equal(await modal.locator('#package').inputValue(),selectedPackage);
    await button('下一步',modal).click();
    assert.equal(await modal.locator('#summary').textContent(), '1 Yama (RS) · 3 Asura (MS) · 1 Oni (CS)');
    assert(await modal.locator('#template option').filter({hasText:'双机部署'}).isDisabled());
    await button('上一步',modal).click();
    await machine(second,true);
    await shot('machines');
    await button('下一步',modal).click();
    await modal.locator('#template').selectOption('2');
    await modal.locator('input[name="oni-hosts"][value="0"]').uncheck();
    assert.equal(await modal.locator('#summary').textContent(), '1 Yama (RS) · 3 Asura (MS) · 1 Oni (CS)');
    await shot('placement');
    await button('保存配置',modal).click();
    await status('待部署');
    assert.equal((await clusters('/dev')).active,0);
    await button('启动参数', row('asura-2')).click();
    await modal.getByText(/--common_cluster_rs_address=file:/).waitFor();
    await button('知道了', modal).click();
    await button('编辑配置').click();
    assert.equal(await modal.locator('#package').inputValue(),selectedPackage);
    await button('下一步',modal).click();
    assert.equal(await modal.locator('[name="asura-count-0"]').inputValue(), '2');
    assert.equal(await modal.locator('[name="asura-count-1"]').inputValue(), '1');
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
    const deployed = await clusters('/dev');
    assert.equal(deployed.config.package.id,selectedPackage);
    assert.equal(deployed.core.version,deployed.config.package.version);
    if (!process.env.PCTL_BROWSER_PACKAGE) assert.equal(deployed.core.version,'0.2.0-browser');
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
    await page.locator('#query').fill('asura-3');
    assert.equal(await page.locator('tr[data-key]:visible').count(),1);
    await language('en');
    assert.equal(await page.getByRole('searchbox').inputValue(), 'asura-3');
    assert.equal(await page.getByRole('combobox', {name:'Filter by role'}).inputValue(), 'asura');
    assert.equal(await page.locator('tr[data-key]:visible').count(),1);
    assert.doesNotMatch(await page.locator('main').innerText(), /\p{Script=Han}/u);
    await button('View partitions').click();
    await modal.getByText('12 partitions · 3 replicas per partition').waitFor();
    await shot('partitions-en');
    await button('OK',modal).click();
    // A slow worker must not be starved by the next 3-second refresh.
    const logs = '**/instances/asura-3/logs?*';
    let reads = 0;
    await page.route(logs,async route => {
      reads++;
      const response = await route.fetch();
      await new Promise(resolve => setTimeout(resolve,3300));
      await route.fulfill({response});
    });
    await button('Logs',row('asura-3')).click();
    await page.waitForFunction(() => document.querySelector('.log-meta')?.textContent.length > 0);
    assert.equal(reads,1);
    await page.unroute(logs);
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
    const before = await clusters('/dev');
    assert.equal(before.endpoint.split(':')[0],first.host);
    assert.equal(before.instances.find(i => i.id === 'asura-3').endpoint.split(':')[0],second.host);
    sdk(before,true);
    await button('扩容').click();
    assert.equal(await modal.locator('input[name=host]:disabled').count(),2);
    await machine(third,true);
    await shot('scale-machines');
    await button('下一步',modal).click();
    await button('添加并启动',modal).click();
    await modal.getByText(/请至少新增/).waitFor();
    const local = modal.locator('input[name="asura-hosts"][value="0"]');
    await local.check();
    await modal.locator('[name="asura-4"]').fill(String(before.instances[0].port));
    await button('添加并启动',modal).click();
    await modal.getByText(/不能使用同一个端口/).waitFor();
    await local.uncheck();
    for (const role of ['asura','oni']) {
      await modal.locator(`input[name="${role}-hosts"][value="2"]`).check();
    }
    assert.equal(await modal.locator('#summary').textContent(),'1 Yama (RS) · 4 Asura (MS) · 2 Oni (CS)');
    const msPort = 18501;
    await modal.locator('[name="asura-4"]').fill(String(msPort));
    await shot('scale-roles');
    await button('添加并启动',modal).click();
    await modal.waitFor({state:'hidden', timeout:120000});
    await page.locator('h1 .badge').filter({hasText:/扩容中|运行中/}).waitFor();
    await row('asura-4').getByText(/心跳正常/).waitFor({timeout:120000});
    await row('oni-2').getByText(/心跳正常/).waitFor();
    const after = await clusters('/dev');
    assert.equal(after.cluster_id,before.cluster_id);
    assert.equal(after.pools[0].id,before.pools[0].id);
    assert.equal(after.instances.find(i => i.id === 'asura-4').endpoint,third.host + ':' + msPort);
    assert.equal(after.instances.find(i => i.id === 'oni-2').endpoint.split(':')[0],third.host);
    for (const old of before.instances) {
      assert.equal(after.instances.find(i => i.id === old.id).pid,old.pid);
    }
    await shot('expanded');
    sdk(after,false);
    console.log('Verified',after.cluster_id,after.core.version,after.instances.map(i => i.id + '@' + i.endpoint).join(', '));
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
    await modal.getByText(/7 active processes in dev/).waitFor();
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
    assert.deepEqual((await clusters()).clusters.map(c => c.name),[copyName]);
    await page.locator('.cluster-name').filter({hasText:copyName}).click();
    await status('待部署');
    await button('编辑配置').click();
    await button('下一步',modal).click();
    await modal.locator('#template').selectOption('2');
    page.once('dialog',prompt => prompt.accept());
    await button('删除模板',modal).click();
    await modal.getByText(/模板已删除/).waitFor();
    await button('取消',modal).click();
    await page.locator('.page-title summary').click();
    await button('删除集群').click();
    await confirm(copyName);
    await page.getByText('还没有集群').waitFor();
    assert.deepEqual((await clusters()).clusters,[]);
    assert.deepEqual(errors,[]);
  } catch (e) {
    await shot('failure');
    for (const req of requests) console.error('Pending',req.url(),req.timing());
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
    if (!process.env.PCTL_BROWSER_NODES) {
      pctl('web','stop');
      for (const c of pctl('cluster','list').clusters) {
        if (c.active) pctl('cluster','stop',c.name,'--confirm',c.name);
      }
    }
    for (const worker of workers) pctl(...worker,'stop');
    rmSync(home,{recursive:true,force:true});
  }
  console.log('Browser lifecycle and cleanup passed.');
})().catch(error => { console.error(error); process.exitCode = 1; });
