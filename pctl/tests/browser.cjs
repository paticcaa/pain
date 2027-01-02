// Optional end-to-end test. Run via ./z.py test test_pctl_browser after installing both packages.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { appendFileSync, copyFileSync, createReadStream, mkdtempSync, mkdirSync, rmSync, writeFileSync } = require('node:fs');
const { basename, join, resolve } = require('node:path');
const { tmpdir } = require('node:os');
const { createServer, isIPv4 } = require('node:net');
const { chromium } = require('playwright');
const http = require('node:http');

const selected = field => field.evaluate(el => el.value);
async function choose(field, value) {
  await field.click();
  const list = await field.getAttribute('aria-controls');
  await field.page().locator(`#${list} [role=option]:has([data-value="${value}"])`).click();
  assert.equal(await selected(field),value);
}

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
  writeFileSync(join(home,'pain-core.json'), JSON.stringify({version:'0.2.0-browser',management_api:9}));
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
  // Redirect the SSH transport to a disposable loopback home.
  assert(process.env.PCTL_TEST_HOST, 'Run via ./z.py test test_pctl_browser');
  env.LD_PRELOAD = process.env.PCTL_TEST_HOST;
  env.TEST_ACCOUNT = home;
  env.HOME = home;
  env.PATH = home + ':' + env.PATH;
  writeFileSync(join(home,'ssh'), `#!/usr/bin/python3
import os, sys
assert sys.argv[-2] in ['127.0.0.2','127.0.0.3']
os.environ['TEST_ACCOUNT'] = os.path.join(os.environ['HOME'],sys.argv[-2])
os.execl('/bin/sh','sh','-c',sys.argv[-1])
`, {mode:0o700});
  const {url} = pctl('web','start','--listen','127.0.0.1:' + await port());
  const {manager_id} = pctl('daemon','start');
  const nodes = [{host:'127.0.0.1'}];
  for (const host of ['127.0.0.2','127.0.0.3']) {
    const listen = String(await port(host));
    const addr = host + ':' + listen;
    const account = join(home,host);
    const root = join(account,'deployment','pain','machine','agent');
    mkdirSync(root,{recursive:true,mode:0o700});
    const program = join(root,'pctl-daemon');
    copyFileSync(resolve('output/bin/pctl-daemon'),program);
    if (host === '127.0.0.3') appendFileSync(program,'another build');
    const daemon = (...args) => JSON.parse(execFileSync(program,
      ['--home',root,'--core-dir',join(home,'missing'),'--json',...args],{env:{...env, TEST_ACCOUNT:account},encoding:'utf8'})).data;
    daemon('start','--listen',addr,'--manager-id',manager_id);
    workers.push({daemon,program});
    nodes.push({host,port:listen});
  }
  return {url,nodes};
}

function sdk(cluster, create) {
  if (!process.env.PCTL_BROWSER_NODES) return;
  const output = execFileSync(process.env.PAIN_DEMO,[
    '--pain_demo_filesystem',cluster.endpoint,'--pain_demo_pool','streams','--pain_demo_path','/before-expansion',
    '--pain_demo_create=' + create,'--pain_base_tracer_otlp_http_exporter_enable=false'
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
    await page.goto(url + '/#/');
    await page.getByText('Cannot load cluster status').waitFor();
    assert.equal(await page.locator('html').getAttribute('lang'), 'en');
    await choose(page.locator('#language'),'zh-CN');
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
  const failures = [];
  const requests = new Set();
  page.on('request', req => requests.add(req));
  page.on('requestfinished', req => requests.delete(req));
  page.on('requestfailed', req => {
    requests.delete(req);
    if (req.failure()?.errorText !== 'net::ERR_ABORTED') console.error(req.url(),req.failure());
  });
  page.on('console', message => {
    if (/Content Security Policy|securitypolicyviolation/i.test(message.text())) errors.push(message.text());
  });
  page.on('pageerror', e => { errors.push(e.message); console.error(e); });
  page.on('response', async response => {
    if (response.status() >= 400) failures.push([response.status(),response.url(),await response.text().catch(() => '')]);
  });
  page.setDefaultTimeout(20000);
  const settle = () => page.evaluate(async () => {
    await document.fonts.ready;
    await new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve)));
    await Promise.allSettled(document.getAnimations()
      .filter(a => a.effect.getTiming().iterations !== Infinity).map(a => a.finished));
  });
  const shot = async name => {
    if (!shots) return;
    if (['draft','running','logs','list'].includes(name)) {
      await page.locator('#toast').waitFor({state:'hidden'});
    }
    await settle();
    await page.screenshot({path:join(shots, name + '.png'), fullPage:await page.locator('.snowui-dialog[data-open=true]').count() === 0 && await page.locator('#drawer').isHidden()});
  };
  const height = selector => page.locator(selector).first().evaluate(n => n.offsetHeight);
  const option = name => page.getByRole('option', {name,exact:true});
  const button = (name, root = page) => root.getByRole('button', {name,exact:true});
  // Query and measure in one browser task so refresh cannot detach the panel in between.
  const panelTop = () => page.evaluate(() => document.querySelector('.instances').getBoundingClientRect().top + scrollY);
  const status = state => page.locator('h1 .badge').filter({hasText:state})
    .waitFor({state:'attached',timeout:['运行中','Running'].includes(state) ? 90000 : 20000});
  const language = async locale => {
    const url = page.url();
    await choose(page.locator('#language'),locale);
    assert.equal(await page.locator('html').getAttribute('lang'), locale);
    assert.equal(page.url(), url);
  };
  const checkMobile = async () => {
    for (const width of [1024,768,320,390]) {
      await page.setViewportSize({width,height:844});
      await settle();
      const overflow = await page.evaluate(() =>
        [...document.querySelectorAll('body, .dash-header, .dash-content, .dash-panel, .kpi, .pools, .pool-row, .topbar, .metrics > .snowui-card, .charts figure, .toolbar, .table-wrap, .cluster-id, td .actions, .role-tabs, .machine, .machine-options, #machine-list, .snowui-dialog[data-open=true] .dialog-body, .snowui-dialog[data-open=true] .dialog-foot, .log-panel, .detail-body, .operation-row, .progress, .progress .actions')].filter(el =>
          !(innerWidth > 740 && el.matches('.table-wrap')) &&
          el.scrollWidth > el.clientWidth).map(el => el.className || el.tagName));
      assert.deepEqual(overflow, [], `Overflow at ${width}px: ${overflow}`);
      const rows = await page.locator('.instances .process-table tbody tr:visible').evaluateAll(rs => rs.map(r => r.offsetHeight));
      assert(rows.every(h => h === (width <= 740 ? 64 : 40)), `Process rows at ${width}px: ${rows}`);
    }
  };
  const menu = section => page.locator('#dash-nav a[href$="/' + section + '"]');
  const modal = page.locator('#modal');
  const roleTab = role => modal.locator('#tab-' + role);
  const roleCounts = () => modal.locator('.role-tabs .count span').allTextContents();
  const roleField = (role,flag) => modal.locator(`#flag-${role}-${flag}`);
  const row = id => page.locator('tr[data-key]').filter({hasText:id});
  async function processAction(action, id) {
    await row(id).locator('.menu button').click();
    await option(action).click();
  }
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
  const remote = modal.locator('textarea[name=remote]');
  const localHost = modal.locator('input[name=host]');
  const preview = modal.locator('#machine-list');
  async function machine(node) {
    const value = node.name || node.host;
    if (node.port) await remote.fill(value + ':' + node.port);
    else await localHost.fill(value);
    await preview.getByText(value,{exact:true}).waitFor();
  }
  async function batchPreview() {
    const include = modal.locator('[name=include_local]');
    const error = modal.locator('#machine-error');
    const summary = modal.locator('#machine-summary');
    const requests = [];
    const track = req => { if (req.url().endsWith('/machines/prepare')) requests.push(req); };
    page.on('request',track);
    await include.press('Space');
    await error.getByText(/请输入远程机器列表/).waitFor();
    await modal.locator('[name=pctl_port]').fill('8082');
    await remote.fill('node[01-02]:8181, node03\n10.0.0.12-14，NODE01:8181 node03');
    await summary.getByText(/6 台机器.*2 个重复项/).waitFor();
    assert.deepEqual(await preview.locator('.machine > code').allTextContents(),
      ['node01','node02','node03','10.0.0.12','10.0.0.13','10.0.0.14']);
    assert.deepEqual(await preview.locator('.machine-port').allTextContents(),
      ['8181','8181','8082','8082','8082','8082']);
    assert(await remote.evaluate(el => el === document.activeElement));
    await shot('batch-preview');
    await checkMobile();
    await preview.scrollIntoViewIfNeeded();
    await shot('mobile-batch-preview');
    await page.setViewportSize({width:1440,height:960});
    await button('移除机器 node02',modal).press('Enter');
    await summary.getByText(/5 台机器/).waitFor();
    assert.equal(await preview.getByText('node02').count(),0);
    // Deleting one entry must not convert an explicit port to a default.
    await remote.fill('node01:8082 node02 node03');
    await summary.getByText('3 台机器').waitFor();
    await button('移除机器 node03',modal).click();
    await modal.locator('[name=pctl_port]').fill('8083');
    await preview.getByText('8083',{exact:true}).waitFor();
    assert.deepEqual(await preview.locator('.machine-port').allTextContents(),['8082','8083']);
    // Let an older preview finish last. It must not replace newer edits.
    let release;
    const held = new Promise(resolve => { release = resolve; });
    const endpoint = '**/api/v1/machines/preview';
    await page.route(endpoint,async route => {
      const response = await route.fetch();
      await held;
      await route.fulfill({response});
    },{times:1});
    const delayed = page.waitForRequest(endpoint);
    await remote.fill('earlier');
    const earlier = await delayed;
    await remote.fill('latest');
    await preview.getByText('latest').waitFor();
    release();
    await (await earlier.response()).finished();
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    assert.deepEqual(await preview.locator('.machine > code').allTextContents(),['latest']);
    await remote.fill('node[01-96]');
    await summary.getByText(/96 台机器/).waitFor();
    assert.equal(await preview.locator('.machine').count(),96);
    await include.check();
    await error.getByText(/最多可添加 96 台/).waitFor();
    await remote.fill('node01\nnode[03-01]');
    await button('准备机器并继续',modal).click();
    await error.getByText(/从小到大/).waitFor();
    assert.match(await error.textContent(),/第 2 行/);
    await page.waitForFunction(() => document.activeElement.tagName === 'TEXTAREA');
    assert.equal(await remote.evaluate(el => el.value.slice(el.selectionStart,el.selectionEnd)),'node[03-01]');
    await remote.fill('10.0.0.1:70000');
    await error.getByText(/1024 到 65535/).waitFor();
    await remote.fill('10.0.0.254-256');
    await error.getByText(/不能超过 255/).waitFor();
    await remote.fill('node01:8080, node01:8081');
    await error.getByText(/已在列表中/).waitFor();
    await remote.clear();
    await modal.locator('[name=pctl_port]').fill('8080');
    await summary.getByText('1 台机器').waitFor();
    await preview.getByRole('button').click();
    assert(!await include.isChecked());
    assert(await localHost.isDisabled());
    await include.check();
    await preview.getByText(first.name || first.host,{exact:true}).waitFor();
    page.off('request',track);
    assert.deepEqual(requests,[]);
  }
  async function previewUpgrade() {
    const {daemon,program} = workers[0];
    daemon('stop');
    appendFileSync(program,'previous build');
    const {manager_id} = pctl('daemon','status');
    await button('部署并启动').click();
    await page.getByRole('dialog',{name:/升级远程 pctl-daemon/}).waitFor();
    await modal.getByText(new RegExp(manager_id)).waitFor();
    assert(await button('取消',modal).evaluate(el => el === document.activeElement));
    await shot('upgrade');
    await checkMobile();
    await shot('mobile-upgrade');
    await page.keyboard.press('Escape');
    await modal.waitFor({state:'hidden'});
    assert.equal((await clusters('/dev')).state,'draft');
    assert.equal(daemon('status').running,false);
    await page.setViewportSize({width:1360,height:900});
    await language('en');
    await button('Deploy and start').click();
    await page.getByRole('dialog',{name:/Upgrade remote pctl-daemon/}).waitFor();
    await button('Upgrade and deploy',modal).waitFor();
    await shot('upgrade-en');
    await checkMobile();
    await button('Cancel',modal).click();
    await modal.waitFor({state:'hidden'});
    await page.setViewportSize({width:1360,height:900});
    await language('zh-CN');
  }
  async function machineUpgrades(cluster) {
    // Exercise the real approval and installer with two isolated loopback workers.
    const before = workers.map(({daemon,program}) => {
      daemon('stop');
      appendFileSync(program,'previous machine build');
      return daemon('start').pid;
    });
    const pids = () => workers.map(worker => worker.daemon('status').pid);
    const notice = page.locator('.daemon-upgrade');
    await menu('machines').click();
    await button('全部升级').waitFor();
    assert.equal(await page.locator('.host-table .upgrade-label').count(),2);
    await shot('machine-upgrades');
    await language('en');
    await checkMobile();
    await shot('machine-upgrades-mobile-en');
    await button('Upgrade all').press('Enter');
    await button('Confirm upgrade',modal).waitFor();
    assert.equal(await modal.locator('.agent-plan li').count(),2);
    await modal.getByText(/every cluster sharing these machines/).waitFor();
    assert(await button('Cancel',modal).evaluate(el => el === document.activeElement));
    await page.keyboard.press('Escape');
    await modal.waitFor({state:'hidden'});
    await page.locator('.daemon-upgrade button:focus').waitFor();
    assert.deepEqual(pids(),before);

    await page.locator('.host-table').getByRole('link',{name:second.host}).click();
    await button('Upgrade daemon').waitFor();
    await language('zh-CN');
    await shot('machine-upgrade-mobile');
    await page.setViewportSize({width:1360,height:900});
    await button('升级 daemon').click();
    await button('确认升级',modal).waitFor();
    assert.deepEqual(await modal.locator('.agent-plan li code:first-child').allInnerTexts(),
      [second.host + ':' + second.port]);
    await shot('machine-upgrade-confirm');
    await button('确认升级',modal).click();
    await page.locator('#toast').getByText(/远程 pctl-daemon 已升级/).waitFor();
    await notice.waitFor({state:'hidden'});
    assert.notEqual(pids()[0],before[0]);
    assert.equal(pids()[1],before[1]);
    await page.locator('.dash-back').click();
    await button('升级 daemon').waitFor();
    assert.equal(await page.locator('.host-table .upgrade-label').count(),1);
    await page.route('**/dev/daemon-upgrades', route => route.fulfill({status:409,json:{
      api_version:2,ok:false,error:{code:'conflict',message:'Inventory changed'}
    }}),{times:1});
    await button('升级 daemon').click();
    await page.locator('#toast').getByText(/Inventory changed/).waitFor();
    await button('升级 daemon').click();
    await button('确认升级',modal).click();
    await page.locator('#toast').getByText(/远程 pctl-daemon 已升级/).waitFor();
    await notice.waitFor({state:'hidden'});
    assert.notEqual(pids()[1],before[1]);
    assert.deepEqual((await clusters('/dev')).instances.map(i => i.pid),cluster.instances.map(i => i.pid));
    assert.deepEqual((await clusters('/dev/daemon-upgrades')).machine_ids,[]);
  }
  async function eventHistory() {
    const create = () => pctl('cluster','create','archive','--machine',first.host);
    const edit = () => pctl('cluster','edit','archive','--asuras','1');
    const remove = () => pctl('cluster','delete','archive','--confirm','archive');
    const ids = (...args) => pctl('cluster','events','archive',...args).events.map(e => e.id);
    const rows = page.locator('.event-table tbody tr:visible');
    const shown = () => rows.evaluateAll(items => items.map(item => item.dataset.id));
    create();
    for (let i = 0; i < 51; i++) edit();
    await page.goto(url + '/#/archive');
    await page.getByRole('tab',{name:'事件'}).click();
    await page.getByText('已加载 50 条').waitFor();
    assert.deepEqual(await shown(),ids('--limit','50'));
    assert.match(await rows.first().locator('td').first().innerText(),/\d{4}年\d{1,2}月\d{1,2}日/);

    // Follow the live edge without reading the rest of the snapshot.
    edit();
    const delta = await page.waitForResponse('**/archive/events?after=*');
    assert.deepEqual([...new URL(delta.url()).searchParams.keys()],['after']);
    await page.locator('.event-table tr[data-id="53"]').waitFor();
    assert.deepEqual(await shown(),ids('--limit','51'));
    await page.route('**/archive/events?cursor=*',route => route.fulfill({status:503}),{times:1});
    await button('加载更早的事件').press('Enter');
    await page.getByText('无法加载事件').waitFor();
    assert.deepEqual(await shown(),ids('--limit','51'));
    await button('重试').click();
    await page.locator('.event-table tr[data-id="1"]').waitFor();
    const snapshot = ids();
    assert.deepEqual(await shown(),snapshot);
    await page.evaluate(() => window.scrollTo(0,800));
    const position = await page.evaluate(() => window.scrollY);
    edit();
    await button('查看新事件').waitFor();
    const latest = await button('查看新事件').boundingBox();
    assert(latest.y >= 0 && latest.y + latest.height <= page.viewportSize().height);
    assert.equal(await page.evaluate(() => window.scrollY),position);
    assert.deepEqual(await shown(),snapshot);
    await button('查看新事件').click();
    await page.locator('.event-table tr[data-id="54"]').waitFor();
    assert.deepEqual(await shown(),ids('--limit','50'));

    await choose(page.locator('#source'),'yama');
    await page.locator('#no-match').waitFor();
    await choose(page.locator('#source'),'pctl');
    await button('更多筛选').press('Enter');
    await modal.locator('[name=kind]').fill('create');
    await modal.locator('[name=object]').fill('archive');
    await modal.locator('[name=since]').fill('2001-01-01T00:00:31');
    await modal.locator('[name=until]').fill('2000-01-01T00:00');
    await button('应用筛选').click();
    await modal.getByText(/结束时间须晚于/).waitFor();
    await modal.locator('[name=until]').fill('2099-01-01T00:00');
    await checkMobile();
    await page.setViewportSize({width:320,height:844});
    const seconds = modal.locator('.snowui-input-date-segment').nth(5);
    const calendar = modal.locator('.snowui-input-date-trigger').first();
    const bounds = await seconds.boundingBox();
    assert(bounds.x + bounds.width <= (await calendar.boundingBox()).x);
    await shot('mobile-event-filters');
    const [filtered] = await Promise.all([
      page.waitForRequest('**/archive/events?*until=*'),
      button('应用筛选').click(),
    ]);
    assert.deepEqual(Object.fromEntries(new URL(filtered.url()).searchParams), {
      limit:'50',source:'pctl',kind:'create',object:'archive',
      since:String(Date.parse('2001-01-01T00:00:31')),until:String(Date.parse('2099-01-01T00:00')),
    });
    await page.getByText(/受保留期限影响/).waitFor();
    assert.deepEqual(await shown(),ids('--source','pctl','--kind','create','--object','archive'));
    await language('en');
    await page.getByText(/Retention limits/).waitFor();
    await button('More filters').click();
    assert.equal(await modal.locator('[name=since]').inputValue(),'2001-01-01T00:00:31');
    await page.keyboard.press('Escape');
    await checkMobile();
    await shot('mobile-event-history-en');
    await language('zh-CN');
    await page.setViewportSize({width:1440,height:960});
    await button('清除筛选').click();
    await page.getByText('已加载 50 条').waitFor();
    await page.locator('#query').fill('已创建集群配置');
    await page.locator('#no-match').waitFor();
    await button('加载更早的事件').click();
    await page.locator('.event-table tr[data-id="1"]').waitFor();
    assert.deepEqual(await shown(),['1']);
    assert.equal(await page.locator('#matches').textContent(),'匹配 1 / 54');
    await shot('event-search');

    // Names and event numbers can be reused by an unrelated deployment.
    remove();
    create();
    await button('立即刷新').click();
    await page.getByText('事件历史可能有缺口').waitFor();
    assert.equal(await rows.count(),0);
    await shot('event-gap');
    await button('重新查询').click();
    await rows.first().waitFor();
    assert.deepEqual(await shown(),ids());
    remove();
    await page.goto(url + '/#/');
    await page.getByText('还没有集群').waitFor();
  }
  async function failedDeployment() {
    // A real, short-lived executable that rejects the core's flags and prints
    // to stderr. Only use it on our disposable loopback worker.
    const dir = join(home,'broken');
    mkdirSync(dir);
    writeFileSync(join(dir,'pain-core.json'), JSON.stringify({version:'test-failure',management_api:9}));
    for (const name of ['yama','asura','oni','sad']) copyFileSync('/bin/ls',join(dir,name));
    const input = execFileSync('tar',['-czf','-','-C',dir,'pain-core.json','yama','asura','oni','sad']);
    const pkg = JSON.parse(execFileSync(binary,['--json','package','import','--name','pain-test.tar.gz'],{env,input})).data;
    const ports = await Promise.all(['yama-1','asura-1','asura-2','asura-3','oni-1','oni-2','oni-3']
      .map(async id => ['--port', id + '=' + await port()]));
    pctl('cluster','create','staging','--machine',first.host,'--machine',second.host + ':' + second.port,
      '--place','yama-1=' + second.host,'--asuras','3','--onis','3','--package',pkg.id,...ports.flat());
    await page.setViewportSize({width:1440,height:960});
    await page.goto(url + '/#/staging');
    await status('待部署');
    const top = await panelTop();
    const agent = second.host + ':' + second.port;
    const error = {code:'conflict',daemon:agent,message:`pctl-daemon ${agent}: Port 8102 for oni-3 is occupied`};
    await page.route('**/clusters/staging/deploy', route =>
      route.fulfill({status:409,json:{api_version:2,ok:false,error}}),{times:1});
    await button('部署并启动').click();
    const toast = page.locator('#toast .snowui-toast');
    await toast.getByText(`staging · 部署失败 · 操作冲突 · ${error.message}`,{exact:true}).waitFor();
    await page.setViewportSize({width:320,height:844});
    await settle();
    assert(await toast.evaluate(el => el.clientHeight > 36 && el.scrollHeight === el.clientHeight));
    await page.setViewportSize({width:1440,height:960});
    await button('部署并启动').click();
    await status('部署失败');
    const failure = await clusters('/staging');
    const op = failure.deployment;
    assert.equal(op.steps.at(-1).instance,'yama-1');
    assert.match(op.output,/yama/);
    assert.equal(await panelTop(),top);
    assert.doesNotMatch(await page.locator('.progress').innerText(),/stdout\.log|\/tmp\//);
    await page.locator('#toast').waitFor({state:'hidden'});
    await shot('failed');
    await button('查看详情').click();
    assert.equal(await page.locator('#drawer #output').textContent(),op.output);
    const original = page.locator('#drawer .failure .snowui-accordion');
    const toggle = original.getByRole('button');
    assert.equal(await toggle.getAttribute('aria-expanded'),'false');
    await toggle.click();
    assert.equal(await original.getByRole('region').locator('code').textContent(),op.error);
    await toggle.click();
    await shot('failed-details');
    await checkMobile();
    await shot('mobile-failed-details');
    await page.keyboard.press('Escape');
    await shot('mobile-failed');
    const mobileTop = await panelTop();
    appendFileSync(join(failure.instances[0].directory,'stdout.log'),'old attempt only\n');
    await Promise.all([
      page.waitForResponse(r => r.url().endsWith('/staging/deploy') && r.status() >= 400),
      button('重试部署').click(),
    ]);
    await status('部署失败');
    assert.equal(await panelTop(),mobileTop);
    const {events} = await clusters('/staging/events');
    const failures = events.filter(e => e.level === 'error');
    assert.equal(failures.length,2);
    assert.equal(typeof failures[0].id,'string');
    assert.equal(failures[1].operation_id,op.operation_id);
    assert(!failures[1].operation);
    const retry = await clusters('/staging/operations/' + failures[0].operation_id);
    assert.notEqual(retry.operation_id,op.operation_id);
    assert.doesNotMatch(retry.output,/old attempt only/);
    await page.getByRole('tab',{name:'事件'}).click();
    await choose(page.locator('#level'),'error');
    await page.locator('.event-table tr:visible button').last().click();
    assert.equal(await page.locator('#drawer #output').textContent(),op.output);
    await page.keyboard.press('Escape');
    // The operation log must remain independently accessible without any events.
    const stagingEvents = '**/clusters/staging/events?limit=*';
    await page.route(stagingEvents, route => route.continue({url:route.request().url() + '&until=1'}));
    await button('清除筛选').click();
    await page.getByText('暂无事件').waitFor();
    const history = '**/clusters/staging/operations';
    await page.route(history, route => route.continue({url:route.request().url() + '?limit=1'}));
    await button('操作历史').press('Enter');
    await button('加载更早的操作').click();
    const attempts = page.locator('.operation-row button');
    await attempts.nth(1).waitFor();
    assert.deepEqual(await attempts.evaluateAll(items => items.map(b => b.dataset.id)),
      [retry.operation_id,op.operation_id]);
    await checkMobile();
    await shot('mobile-operation-history');
    await attempts.last().press('Enter');
    assert.equal(await page.locator('#drawer #output').textContent(),op.output);
    // Check the value passed to the clipboard without touching the host clipboard.
    await page.evaluate(() => Object.defineProperty(navigator,'clipboard',{
      configurable:true, value:{writeText:async text => { window.copiedId = text; }},
    }));
    await button('复制操作 ID').click();
    assert.equal(await page.evaluate(() => window.copiedId),op.operation_id);
    await page.evaluate(() => { delete navigator.clipboard; delete window.copiedId; });
    await button('返回操作历史').click();
    assert(await attempts.last().evaluate(el => el === document.activeElement));
    await page.setViewportSize({width:1440,height:960});
    await shot('operation-history');
    await page.keyboard.press('Escape');
    assert(await button('操作历史').evaluate(el => el === document.activeElement));
    await page.unroute(history);
    await page.unroute(stagingEvents);
    await page.locator('.page-title .menu button').click();
    await option('删除集群').click();
    await confirm('staging');
    await page.getByText('还没有集群').waitFor();
  }
  async function dashboard(cluster) {
    const cards = page.locator('.kpi');
    const machines = cluster.config.machines.map(m => m.host);
    const picker = page.locator('#machine-picker');
    const back = page.locator('.dash-back');
    await cards.first().waitFor();
    assert.equal(await selected(page.locator('#cluster-picker')),cluster.name);
    assert.equal(await page.locator('.process-table, .dash-header .sample-label').count(),0);
    assert.deepEqual((await cards.locator('strong').allInnerTexts()).map(n => n.trim()),
      [String(machines.length),'5 / 5','4 / 4','0']);
    assert.deepEqual(await page.locator('.host-table a').allTextContents(),machines);
    assert.deepEqual(await page.locator('.overview-grid .sample-label').allInnerTexts(),['Sample data','Sample data']);
    await shot('dashboard-en');
    await checkMobile();
    await shot('dashboard-mobile-en');
    await language('zh-CN');
    await page.getByText('尚未创建 Pool').waitFor();
    await checkMobile();
    await shot('dashboard-mobile');
    await page.setViewportSize({width:1360,height:900});
    await shot('dashboard');

    // Both a clean URL and a sample bookmark resolve through the real catalog.
    for (const path of ['/','/#/demo/east/machines']) {
      await page.goto(url + path);
      await page.waitForURL(url + '/#/dev');
      await cards.first().waitFor();
      assert.deepEqual(await page.locator('.host-table a').allTextContents(),machines);
    }
    const percent = async key => (await page.locator('.slice.' + key).getAttribute('aria-label')).split(' · ').at(-1);
    const donut = page.locator('.donut > svg');
    assert.equal(await height('.storage-panel .donut'),120);
    assert.deepEqual(await page.locator('.capacity .glyph').evaluateAll(dots => dots.map(dot => getComputedStyle(dot).color)),
      ['rgb(0, 0, 0)','rgb(51, 209, 255)']);
    await donut.hover({position:{x:104,y:55}});
    await page.getByText(await percent('used'),{exact:true}).waitFor();
    await donut.hover({position:{x:60,y:60}});
    await page.getByText(await percent('used'),{exact:true}).waitFor({state:'hidden'});
    await page.mouse.move(0,0);
    const slider = page.getByRole('slider',{name:'吞吐量'});
    await slider.press('ArrowLeft');
    assert.notEqual(await selected(slider),'48');
    await page.getByRole('radio',{name:'24 小时'}).click();
    await page.locator('.tracks a[href$="/latency"]').click();
    await page.getByRole('slider',{name:'请求延迟 P99'}).waitFor();
    assert.equal(await page.getByRole('radio',{name:'24 小时'}).getAttribute('aria-checked'),'true');
    await shot('dashboard-performance');
    await page.getByRole('tab',{name:'IOPS'}).click();
    await page.getByRole('slider',{name:'IOPS'}).waitFor();
    await button('IOPS',page.locator('.load-table')).click();
    assert.equal(await page.locator('.load-table th[aria-sort=descending]').innerText(),'IOPS ↓');
    await checkMobile();
    await page.setViewportSize({width:1360,height:900});
    await back.click();
    await menu('capacity').click();
    await page.locator('.storage-table').waitFor();
    await shot('dashboard-capacity');
    await page.locator('.slice.free').focus();
    await page.getByText(await percent('free'),{exact:true}).waitFor();
    await page.keyboard.press('Escape');
    await page.getByText(await percent('free'),{exact:true}).waitFor({state:'hidden'});
    const top = page.locator('.storage-table tbody tr').first();
    const week = await top.innerText();
    await page.getByRole('radio',{name:'24 小时'}).click();
    assert.notEqual(await top.innerText(),week);
    await checkMobile();
    await shot('dashboard-capacity-mobile');
    await page.setViewportSize({width:1360,height:900});
    const oni = cluster.instances.find(i => i.role === 'oni');
    await top.click();
    await picker.waitFor();
    assert.equal(await selected(picker),machines[oni.machine]);
    assert.equal(await page.locator('.machine-roles tr[data-key]').count(),
      cluster.instances.filter(i => i.machine === oni.machine).length);
    assert.match(await row(oni.id).innerText(),/上次心跳时间/);
    assert.equal(await row(oni.id).locator('td').nth(2).innerText(),String(oni.pid));
    assert.equal(await page.locator('.dash-content .sample-label').count(),0);
    await page.getByText(/采样时间/).waitFor();
    await cards.first().locator('strong').filter({hasText:/%/}).waitFor();
    assert.match(await cards.nth(1).locator('strong').innerText(),/\d+(\.\d+)? %/);
    await shot('dashboard-machine');
    // Supply two separated runs of measurements without waiting hours for real buckets.
    const metrics = '**/api/v1/clusters/dev/metrics**';
    const machineId = cluster.config.machines[oni.machine].machine_id;
    const points = [null, 10, 15, null, 20, 25];
    const history = [
      {span_ms:3600000, from_ms:Date.now()-3600000, cpu:points, memory:points, io:[0,0], network:points},
      {span_ms:604800000, from_ms:Date.now()-604800000, cpu:[20,30], memory:points, io:[0,0], network:points}
    ];
    await page.route(metrics, route => route.fulfill({json:{api_version:2,ok:true,data:{
      [machineId]:{cpu:23.5,memory:40,read:0,write:0,rx:1024,tx:2048,history,time_ms:Date.now()}
    }}}));
    await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
    await cards.first().getByText('23.5 %').waitFor();
    await page.getByRole('radio',{name:'1 小时'}).press('Space');
    assert.equal(await cards.first().locator('polyline').count(),2);
    assert.doesNotMatch(await cards.nth(2).locator('polyline').getAttribute('points'),/NaN|Infinity/);
    assert.match(await cards.nth(2).innerText(),/读 0 B\/s · 写 0 B\/s/);
    assert.match(await cards.nth(3).innerText(),/收 1 KiB\/s · 发 2 KiB\/s/);
    await page.getByRole('radio',{name:'7 天'}).click();
    assert.equal(await cards.first().locator('polyline').count(),1);
    await shot('dashboard-machine-history');
    await page.unroute(metrics);
    await processAction('停止',oni.id);
    await modal.getByText(new RegExp(oni.id)).first().waitFor();
    await button('取消',modal).click();
    await modal.waitFor({state:'hidden'});
    await button(oni.id,row(oni.id)).click();
    await page.locator('#drawer .log-info').getByText(/上次心跳时间/).waitFor();
    await page.keyboard.press('Escape');
    await page.reload();
    await picker.waitFor();
    assert.equal(await selected(picker),machines[oni.machine]);
    const other = cluster.instances.find(i => i.machine !== oni.machine);
    await choose(picker,machines[other.machine]);
    await row(other.id).waitFor();
    assert.equal(await row(oni.id).count(),0);
    // A missing daemon response must not erase a heartbeat reported by Yama.
    const member = cluster.instances.find(i => i.machine === other.machine && i.membership);
    const snapshot = '**/api/v1/clusters/dev';
    await page.route(snapshot,async route => {
      const response = await route.fetch();
      const json = await response.json();
      const instance = json.data.instances.find(i => i.id === member.id);
      Object.assign(instance,{health:'unknown',pid:null,uptime_seconds:null,error:'Daemon unreachable'});
      json.data.running--;
      await route.fulfill({response,json});
    });
    await page.route(metrics, route => route.fulfill({json:{api_version:2,ok:true,data:{}}}));
    await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
    await row(member.id).getByText('未知',{exact:true}).waitFor();
    assert.match(await row(member.id).innerText(),/Daemon unreachable.*心跳正常/);
    await page.getByText('暂无监控数据').waitFor();
    assert.deepEqual((await cards.locator('strong').allInnerTexts()).map(s => s.trim()),['—','—','—','—']);
    await shot('dashboard-machine-unavailable');
    await page.unroute(metrics);
    await page.unroute(snapshot);
    await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
    await row(member.id).getByText('运行中',{exact:true}).waitFor();
    await page.getByText(/采样时间/).waitFor();
    await checkMobile();
    await shot('dashboard-machine-mobile');
    await button('导航').click();
    await page.keyboard.press('Escape');
    assert.equal(await button('导航').getAttribute('aria-expanded'),'false');
    await page.setViewportSize({width:1360,height:900});
    await back.click();
    await page.locator('.host-table').waitFor();
    assert.equal(await page.locator('.host-table .sample-label').count(),0);
    await page.locator('.host-table tbody tr').first().getByText(/%/).first().waitFor();
    assert.deepEqual((await page.locator('.host-table th').allInnerTexts()).slice(4,8),
      ['CPU','内存','磁盘 I/O','网络收发']);
    await shot('dashboard-machines');
    await language('en');
    await checkMobile();
    assert.equal(await page.locator('.host-table tbody tr').first().locator('td[data-label]:visible').count(),4);
    await shot('dashboard-machines-mobile-en');
    await page.locator('.host-table a').first().click();
    await picker.waitFor();
    await shot('dashboard-machine-mobile-en');
    await page.setViewportSize({width:1360,height:900});
    await menu('all').click();
    await page.locator('.all-table').waitFor();
    assert.equal(await page.locator('.all-table tbody tr').count(),machines.length);
    await menu('events').click();
    await page.locator('.event-table').waitFor();
    await menu('pools').click();
    await button('Create pool').waitFor();
    await menu('instances').click();
    await row('asura-3').locator('.machine-link').click();
    await picker.waitFor();
    assert.equal(await selected(picker),machines[cluster.instances.find(i => i.id === 'asura-3').machine]);
    await menu('instances').click();
    await page.locator('#processes-tab').waitFor();
  }
  try {
    await verifyFallback(page.context().browser(), url);
    await page.goto(url);
    await page.getByText('还没有集群').waitFor();
    assert.equal(await page.title(), '集群管理 · Pain');
    assert.equal(await page.locator('.brand').innerText(), 'Pain');
    assert.equal(await selected(page.getByRole('button', {name:'语言'})), 'zh-CN');
    assert(await page.locator('.brand img').evaluate(async img => { await img.decode(); return img.naturalWidth > 0; }));
    assert(await page.evaluate(async () => (await document.fonts.load('600 24px Inter', 'Pain')).length > 0));
    const [en, zh] = await page.evaluate(async () => {
      const schema = obj => Object.fromEntries(Object.entries(obj).map(([key, value]) =>
        [key, typeof value === 'object' ? schema(value) : typeof value]));
      return [schema((await import('/en.js')).default), schema((await import('/zh-CN.js')).default)];
    });
    assert.deepEqual(en, zh);
    assert.equal(await page.locator('.metrics, .charts').count(),0);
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
    assert.equal(await height('.snowui-dialog .snowui-input'),44);
    assert.equal(await height('.dialog-foot .snowui-button[type=submit]'),36);
    await name.fill('bad name');
    await button('Prepare and continue',modal).click();
    assert.match(await name.evaluate(input => input.validationMessage), /Use letters/);
    await name.fill('dev');
    await modal.getByLabel('Remote machine list').fill('node[1-97]');
    await modal.getByText(/Use at most 96/).waitFor();
    await remote.clear();
    await modal.locator('input[name=host]').fill('127.invalid');
    await button('Prepare and continue',modal).click();
    await modal.getByText(/Enter a machine IPv4/).waitFor();
    await shot('create-en');
    await checkMobile();
    await shot('mobile-create-en');
    await page.setViewportSize({width:1360,height:900});
    await machine(first);
    await button('Prepare and continue',modal).click();
    await roleTab('oni').click();
    assert.equal(await selected(roleField('oni','pain_oni_store')),'memory://');
    await modal.locator('#role-oni').getByText('Log level',{exact:false}).waitFor();
    assert.deepEqual(await modal.locator('.role-tabs [role=tab]').evaluateAll(tabs => tabs.map(tab => tab.getAttribute('aria-label'))), ['Yama', 'Asura', 'Oni']);
    assert.equal(await height('.snowui-tab.role-tabs'),24);
    assert.equal(await height('#role-oni .quantity .snowui-input'),44);
    const steps = modal.locator('#role-oni .quantity .snowui-input-stepper button');
    await steps.first().click();
    assert.deepEqual(await roleCounts(),['1','3','2']);
    assert.equal(await modal.locator('#role-oni .port-fields input').count(),2);
    await steps.last().click();
    assert.deepEqual(await roleCounts(),['1','3','1']);
    await shot('roles-en');
    await checkMobile();
    await shot('mobile-roles-en');
    await page.setViewportSize({width:1440,height:960});
    await button('Cancel',modal).click();
    await language('zh-CN');
    if (!process.env.PCTL_BROWSER_NODES) {
      await eventHistory();
      await failedDeployment();
    }
    await button('创建集群').click();
    await modal.locator('input[name=name]').fill('dev');
    await modal.locator('input[name=host]').fill('127.invalid');
    await button('准备机器并继续',modal).click();
    await modal.getByText(/请输入机器的 IPv4/).waitFor();
    await machine(first);
    await batchPreview();
    await remote.fill(first.name || first.host);
    await button('准备机器并继续',modal).click();
    await modal.getByText(/已在列表中/).waitFor();
    await machine(second);
    if (workers.length) {
      // A different service on the agent port must block placement, not overwrite the host.
      workers[0].daemon('stop');
      let unidentified = true;
      const other = http.createServer((_,res) => {
        if (unidentified) res.setHeader('x-pctl-version','0.2.0');
        res.end(unidentified ? 'OK' : 'other');
      });
      await new Promise(resolve => other.listen(Number(second.port),second.host,resolve));
      try {
        const layout = () => preview.evaluate(list => [list.offsetHeight,list.scrollTop,
          ...Array.from(list.children,row => row.offsetHeight)]);
        const before = await layout();
        const issue = page.locator('.machine-popover');
        await button('准备机器并继续',modal).click();
        const identity = button('无法确认身份',preview);
        await identity.waitFor();
        assert(await modal.locator('#roles-step').isHidden());
        assert.equal(await modal.locator('#machine-summary').textContent(),'1/2 台已就绪');
        assert.deepEqual(await layout(),before);
        assert.doesNotMatch(await preview.ariaSnapshot(),/已有 pctl|Cannot verify/);
        await identity.press('Enter');
        await issue.getByText(/无法核实这台机器的 daemon 身份/).waitFor();
        await issue.getByText(/Cannot verify pctl-daemon ownership/).waitFor();
        assert.equal(await identity.getAttribute('aria-expanded'),'true');
        assert.deepEqual(await layout(),before);
        await shot('machine-identity');
        await page.keyboard.press('Escape');
        await issue.waitFor({state:'hidden'});
        assert(await identity.evaluate(el => el === document.activeElement));
        assert.deepEqual(await layout(),before);
        unidentified = false;
        await button('重试失败项',modal).click();
        const occupied = button('端口被占用',preview);
        await occupied.waitFor();
        assert.deepEqual(await layout(),before);
        await modal.getByLabel('仅看异常').press('Space');
        assert.equal(await preview.locator('.machine:visible').count(),1);
        await shot('machine-failure');
        await checkMobile();
        await occupied.scrollIntoViewIfNeeded();
        const mobile = await layout();
        await occupied.click();
        await issue.getByText(/其他服务正在使用这个端口/).waitFor();
        await issue.getByText(/Another service/).waitFor();
        assert.deepEqual(await layout(),mobile);
        await shot('mobile-machine-failure');
        await page.mouse.click(4,4);
        await issue.waitFor({state:'hidden'});
        assert.equal(await occupied.getAttribute('aria-expanded'),'false');
        assert.deepEqual(await layout(),mobile);
      } finally {
        await new Promise(resolve => other.close(resolve));
      }
      await page.setViewportSize({width:1440,height:960});
      const retry = page.waitForRequest('**/api/v1/machines/prepare');
      await button('重试失败项',modal).press('Enter');
      assert.deepEqual((await retry).postDataJSON().machines,[{host:second.host,pctl_port:Number(second.port)}]);
    } else {
      await button('准备机器并继续',modal).click();
    }
    await modal.locator('#roles-step').waitFor();
    assert.equal(await modal.locator('[role=tabpanel]:visible').count(),1);
    const yamaHosts = modal.locator('[name=yama-hosts]');
    assert(await yamaHosts.first().isChecked());
    await yamaHosts.nth(1).check();
    assert.deepEqual(await roleCounts(),['2','3','2']);
    await roleTab('oni').click();
    await button('保存配置',modal).click();
    await modal.getByText(/请选择 1、3 或 5 个 Yama/).waitFor();
    const yamaPort = modal.locator('[name=yama-2]');
    await yamaPort.fill('28433');
    await modal.locator('[name=yama-count-1]').fill('2');
    assert.deepEqual(await roleCounts(),['3','3','2']);
    assert.equal(await yamaPort.inputValue(),'28433');
    assert(await yamaPort.evaluate(el => el.scrollWidth === el.clientWidth));
    assert(await modal.locator('[name=yama-3]').isVisible());
    await modal.locator('.dialog-body').evaluate(el => el.scrollTop = 0);
    await shot('yama-replicas');
    await roleTab('yama').press('ArrowRight');
    assert.equal(await roleTab('asura').getAttribute('aria-selected'),'true');
    assert(await modal.locator('#role-yama').isHidden());
    const snapshot = roleField('asura','pain_asura_raft_snapshot_interval_s');
    const search = modal.locator('#role-asura input[type=search]');
    await snapshot.fill('-2');
    await search.fill('election');
    assert(await snapshot.isHidden());
    await roleTab('oni').click();
    await button('保存配置',modal).click();
    assert(await snapshot.isVisible());
    assert.match(await snapshot.evaluate(input => input.validationMessage), /整数/);
    await snapshot.fill('60');
    await search.fill('snapshot');
    await roleTab('yama').click();
    await roleTab('asura').click();
    assert.equal(await search.inputValue(),'snapshot');
    await search.clear();
    await roleTab('yama').click();
    const heartbeat = roleField('yama','pain_yama_heartbeat_interval_ms');
    await heartbeat.fill('5000');
    await roleTab('oni').click();
    await button('保存配置',modal).click();
    assert(await heartbeat.isVisible());
    await modal.getByText(/心跳间隔必须小于/).waitFor();
    await heartbeat.fill('1000');
    await roleTab('asura').click();
    await choose(roleField('asura','pain_asura_log_level'),'warn');
    await button('上一步',modal).click();
    assert.equal(await preview.locator('.machine[data-state=ready]:visible').count(),2);
    assert(await modal.locator('[name=failed]').isHidden());
    await shot('machines-ready');
    await button('继续配置角色',modal).click();
    assert.equal(await selected(roleField('asura','pain_asura_log_level')),'warn');
    await button('另存为模板',modal).click();
    await modal.locator('#template-name').fill('双机部署');
    await modal.locator('#template-name').press('Enter');
    await modal.getByText('模板已保存').waitFor();
    await choose(modal.locator('#template'),'1');
    assert.equal(await snapshot.inputValue(),'30');
    assert.deepEqual(await roleCounts(),['1','1','1']);
    await choose(modal.locator('#template'),'2');
    assert.equal(await snapshot.inputValue(),'60');
    assert.equal(await selected(roleField('asura','pain_asura_log_level')),'warn');
    await snapshot.fill('45');
    await modal.locator('[data-flag=pain_asura_raft_snapshot_interval_s] [data-action=reset-flag]').click();
    assert.equal(await snapshot.inputValue(),'60');
    assert.deepEqual(await roleCounts(),['3','3','2']);
    await shot('roles');
    await checkMobile();
    await shot('mobile-roles');
    const body = modal.locator('.dialog-body');
    await modal.locator('#role-asura .role-flags').evaluate(el => el.scrollIntoView({block:'start'}));
    await shot('mobile-role-flags');
    const position = await body.evaluate(el => el.scrollTop);
    assert(position > 100);
    await roleTab('yama').click();
    await roleTab('asura').click();
    assert.equal(await body.evaluate(el => el.scrollTop),position);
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
    const importer = page.locator('#import-package');
    assert.equal(await page.locator('select').count(),0);
    await button('导入部署包',modal).click();
    assert(await button('导入',importer).isDisabled());
    await shot('import-file');
    await importer.locator('#archive').setInputFiles(archive);
    await button('导入',importer).click();
    await modal.getByText('已导入并选中 ' + basename(archive)).waitFor({timeout:120000});
    const selectedPackage = await selected(modal.locator('#package'));
    assert.equal(selectedPackage,execFileSync('sha256sum',[archive],{encoding:'utf8'}).slice(0,64));
    await shot('create');
    await button('导入部署包',modal).click();
    await importer.locator('#archive').setInputFiles({name:'invalid.zip',mimeType:'application/zip',buffer:Buffer.from('invalid')});
    await button('导入',importer).click();
    await importer.getByText(/导入失败/).waitFor();
    await importer.getByRole('tab',{name:'远程主机'}).click();
    await importer.locator('[name=host]').fill('build-host');
    await importer.locator('[name=path]').fill('relative.tar.gz');
    await button('导入',importer).click();
    await importer.getByText(/absolute/).waitFor();
    await importer.locator('[name=path]').fill('/srv/releases/pain-core.tar.gz');
    await shot('import-remote');
    await checkMobile();
    await shot('mobile-import-remote');
    await page.setViewportSize({width:1440,height:960});
    await importer.getByRole('tab',{name:'URL'}).click();
    await importer.locator('[name=url]').fill('https://example.com/pain-core.tar.gz');
    await shot('import-url');
    await importer.getByRole('tab',{name:'远程主机'}).click();
    assert.equal(await importer.locator('[name=path]').inputValue(),'/srv/releases/pain-core.tar.gz');
    await button('取消',importer).click();
    assert.equal(await selected(modal.locator('#package')),selectedPackage);
    if (!process.env.PCTL_BROWSER_NODES) {
      // Serve the same archive through a release-style redirect and verify deduplication.
      const server = http.createServer((req,res) => {
        if (req.url === '/release.tar.gz') return res.writeHead(302,{location:'/asset'}).end();
        createReadStream(archive).pipe(res);
      });
      await new Promise(resolve => server.listen(0,'127.0.0.1',resolve));
      try {
        await choose(modal.locator('#package'),'default');
        await button('导入部署包',modal).click();
        await importer.getByRole('tab',{name:'URL'}).click();
        await importer.locator('[name=url]').fill(`http://127.0.0.1:${server.address().port}/release.tar.gz`);
        await button('导入',importer).click();
        await importer.waitFor({state:'hidden',timeout:120000});
      } finally {
        server.close();
      }
    }
    assert.equal(await selected(modal.locator('#package')),selectedPackage);
    await button('准备机器并继续',modal).click();
    await modal.locator('#roles-step').waitFor();
    assert.deepEqual(await roleCounts(),['1','3','1']);
    await modal.locator('#template').click();
    assert(await page.getByRole('option',{name:/双机部署/}).isDisabled());
    await page.keyboard.press('End');
    const lastEnabled = page.getByRole('option',{disabled:false}).last();
    assert.equal(await modal.locator('#template').getAttribute('aria-activedescendant'),await lastEnabled.getAttribute('id'));
    await page.keyboard.press('Escape');
    assert.equal(await selected(modal.locator('#template')),'0');
    assert(await modal.isVisible());
    await button('上一步',modal).click();
    await machine(second);
    await shot('machines');
    await button('准备机器并继续',modal).click();
    await choose(modal.locator('#template'),'2');
    await roleTab('asura').click();
    await choose(roleField('asura','pain_asura_log_level'),'info');
    assert.equal(await modal.locator('[data-flag=pain_asura_log_level] small').innerText(),'模板值 warn');
    await shot('role-override');
    await roleTab('oni').click();
    await modal.locator('input[name="oni-hosts"][value="0"]').uncheck();
    assert.deepEqual(await roleCounts(),['3','3','1']);
    // Loopback workers share the developer's port space.
    if (workers.length) {
      for (const role of ['yama','asura','oni']) {
        await roleTab(role).click();
        for (const field of await modal.locator('#role-' + role + ' .port-fields input').all()) {
          await field.fill(String(await port()));
        }
      }
    }
    await shot('placement');
    await button('保存配置',modal).click();
    await status('待部署');
    const draft = await clusters('/dev');
    assert.equal(draft.active,0);
    assert.equal(draft.endpoint,'list://' + draft.instances.slice(0,3).map(i => i.endpoint).join(','));
    assert.deepEqual(draft.instances.slice(0,3).map(i => i.machine),[0,1,1]);
    await checkMobile();
    await shot('mobile-yama-draft');
    await page.setViewportSize({width:1440,height:960});
    assert.equal(await row('asura-2').locator('td').count(),3);
    assert.equal(await height('.process-table tbody tr'),40);
    await button('启动参数', row('asura-2')).click();
    await modal.getByText('--pain_asura_cluster_id=' + draft.config.cluster_id).waitFor();
    await button('知道了', modal).click();
    await page.locator('.page-title .menu button').click();
    await option('编辑配置').click();
    assert.equal(await selected(modal.locator('#package')),selectedPackage);
    await button('准备机器并继续',modal).click();
    await roleTab('yama').click();
    assert.equal(await modal.locator('[name=yama-count-1]').inputValue(),'2');
    await yamaHosts.nth(1).uncheck();
    assert.deepEqual(await roleCounts(),['1','3','1']);
    await roleTab('asura').click();
    assert.equal(await snapshot.inputValue(),'60');
    assert.equal(await selected(roleField('asura','pain_asura_log_level')),'info');
    assert(await modal.locator('[data-flag=pain_asura_log_level] [data-action=reset-flag]').isVisible());
    assert.equal(await modal.locator('[name="asura-count-0"]').inputValue(), '2');
    assert.equal(await modal.locator('[name="asura-count-1"]').inputValue(), '1');
    assert.equal(await modal.locator('[name="tracing"]').isChecked(), false);
    await button('保存配置', modal).click();
    await modal.waitFor({state:'hidden'});
    const draftTop = await panelTop();
    await shot('draft');
    await language('en');
    await status('Draft');
    await shot('draft-en');
    await button('Operation history').click();
    await page.locator('#drawer').getByText('No operations yet').waitFor();
    await page.keyboard.press('Escape');
    await language('zh-CN');
    if (workers.length) await previewUpgrade();
    await button('部署并启动').click();
    if (workers.length) await button('升级并部署',modal).click();
    await status('部署中');
    assert.equal(await panelTop(),draftTop);
    await shot('deploy');
    await language('en');
    await button('View details').click();
    await page.locator('#drawer').getByText('Check addresses and ports').waitFor();
    await page.keyboard.press('Escape');
    assert.doesNotMatch(await page.locator('.progress').innerText(), /\p{Script=Han}/u);
    await shot('deploy-en');
    await page.reload();
    await status('Running');
    const deployed = await clusters('/dev');
    assert.equal(deployed.config.package.id,selectedPackage);
    assert.equal(deployed.core.version,deployed.config.package.version);
    if (!process.env.PCTL_BROWSER_PACKAGE) assert.equal(deployed.core.version,'0.2.0-browser');
    assert.equal(await page.title(), 'dev · Pain');
    assert.equal(deployed.config.template_flags.asura.pain_asura_log_level,'warn');
    assert.equal(deployed.config.flags.asura.pain_asura_log_level,'info');
    await dashboard(deployed);
    const runningTop = await panelTop();
    const flags = '/dev/instances/asura-3/flags';
    await processAction('Runtime settings','asura-3');
    await modal.locator('#flag-current').waitFor();
    assert.equal(await selected(modal.locator('#flag-name')),'pain_asura_log_level');
    assert(await button('Restore role value',modal).isDisabled());
    assert.equal(await modal.locator('#flag-current').innerText(),'info');
    assert(await button('Apply changes',modal).isDisabled());
    await choose(modal.locator('#flag-value'),'debug');
    assert.equal(await modal.locator('[name=persist]').isChecked(),false);
    await shot('runtime-en');
    await checkMobile();
    await shot('mobile-runtime-en');
    await page.setViewportSize({width:1440,height:960});
    // A concurrent operator changed the flag after this dialog was opened.
    const other = await page.request.post(url + '/api/v1/clusters' + flags,{
      headers:{'X-Pctl':'1',Origin:url},
      data:{name:'pain_asura_log_level',value:'warn',expected:'info',persist:false,
        pid:deployed.instances.find(i => i.id === 'asura-3').pid}
    });
    assert(other.ok(),await other.text());
    await button('Apply changes',modal).click();
    await button('Refresh now',modal).click();
    await modal.locator('#flag-current').waitFor();
    assert.equal(await modal.locator('#flag-current').innerText(),'warn');
    assert.equal(await selected(modal.locator('#flag-value')),'warn');
    assert(await button('Apply changes',modal).isDisabled());
    await choose(modal.locator('#flag-value'),'debug');
    await button('Apply changes',modal).click();
    await modal.waitFor({state:'hidden'});
    const temporary = await clusters(flags);
    assert.equal(temporary.pid,deployed.instances.find(i => i.id === 'asura-3').pid);
    const level = temporary.flags.find(f => f.name === 'pain_asura_log_level');
    assert.equal(level.value,'debug');
    assert.equal(level.startup,'info');
    await button('Create pool').click();
    await modal.getByText('12 partitions · 36 replicas').waitFor();
    await modal.getByText('Custom path split keys').click();
    await modal.locator('textarea').fill('/m');
    await modal.getByText('2 partitions · 6 replicas').waitFor();
    await shot('pool-create-en');
    const createPool = '**/api/v1/clusters/dev/pools';
    await page.route(createPool,route => route.fulfill({status:409,
      json:{api_version:2,ok:false,error:{code:'conflict',message:'Invalid <key>'}}}),{times:1});
    await button('Create pool',modal).click();
    assert(await modal.locator('[name=name]:invalid').isVisible());
    await modal.locator('[name=name]').fill('archive');
    await modal.locator('[name=replicas]').fill('2');
    await button('Create pool',modal).click();
    await modal.waitFor({state:'hidden'});
    const poolError = page.locator('.pools [role=alert]');
    await poolError.getByText(/archive.*Invalid <key>/).waitFor();
    assert.equal(await page.locator('.pools .pool-row').count(),0);
    await shot('pool-error-en');
    await button('Edit and retry',poolError).click();
    assert.equal(await modal.locator('[name=name]').inputValue(),'archive');
    assert.equal(await modal.locator('[name=replicas]').inputValue(),'2');
    assert.equal(await modal.locator('textarea:visible').inputValue(),'/m');
    await modal.getByText('2 partitions · 4 replicas').waitFor();
    await button('Cancel',modal).click();
    await button('Close',poolError).click();
    await poolError.waitFor({state:'hidden'});
    await language('zh-CN');
    await status('运行中');
    assert.equal(await page.locator('tr[data-key]').count(),5);
    await processAction('运行时配置','asura-3');
    await modal.locator('[name=persist]').check();
    await page.waitForResponse(r => r.url().endsWith('/clusters/dev') && r.request().method() === 'GET');
    assert(await modal.locator('[name=persist]').isChecked());
    await shot('runtime');
    await button('应用修改',modal).click();
    await modal.waitFor({state:'hidden'});
    assert.equal((await clusters(flags)).flags.find(f => f.name === 'pain_asura_log_level').startup,'debug');
    await processAction('运行时配置','asura-3');
    await button('恢复角色值',modal).click();
    await modal.getByText(/清除 asura-3 的此项覆盖/).waitFor();
    assert.equal(await selected(modal.locator('#flag-value')),'info');
    assert(await modal.locator('[name=persist]').isChecked());
    await button('应用修改',modal).click();
    await modal.waitFor({state:'hidden'});
    assert.equal((await clusters(flags)).flags.find(f => f.name === 'pain_asura_log_level').startup,'info');
    await page.getByText(/集群已初始化/).waitFor();
    assert.equal(await page.locator('.process-table .health[title*="心跳正常"]').count(),4);
    assert.deepEqual(await page.locator('.process-table tbody tr').evaluateAll(rs => rs.map(r => r.offsetHeight)),
      deployed.instances.map(() => 40));
    assert.doesNotMatch(await page.locator('.process-table tbody').innerText(), /心跳正常|日志|Leader|Asura|Oni|Yama/);
    await button('asura-1',row('asura-1')).click();
    const details = page.locator('.log-info');
    await details.getByText(/心跳正常.*副本.*Leader/).waitFor();
    await details.getByText(/上次心跳时间/).waitFor();
    await details.getByRole('button').press('Enter');
    await details.getByRole('region').getByText(/--pain_/).waitFor();
    await page.keyboard.press('Escape');
    await button('创建 Pool').click();
    await modal.locator('input[name=name]').fill('streams');
    await modal.getByText('12 个分片 · 36 个副本').waitFor();
    await shot('pool-create');
    // Hold the real POST open while the list transitions from no snapshot to partial elections.
    const clusterPath = '**/api/v1/clusters/dev';
    let pendingPool;
    await page.route(createPool,route => { pendingPool = route; });
    const pools = page.locator('.pools');
    const streams = pools.locator('.pool-row').filter({hasText:'streams'});
    const checkPoolColumns = async () => {
      const columns = await pools.locator('.pool-row').evaluateAll(rows => rows.map(row =>
        ['b','.badge','.muted','button'].map(s => row.querySelector(s).getBoundingClientRect().left)));
      assert.deepEqual(columns[0],columns[1]);
    };
    try {
      await button('创建 Pool',modal).press('Enter');
      await modal.waitFor({state:'hidden'});
      await streams.getByText('创建中').waitFor();
      assert.equal(await pools.getByRole('button').count(),0);
      const partial = ['other','streams'].map(name => ({name,ready:false,replica_count:3,
        partitions:Array.from({length:12},(_,i) => ({leader:i < 7 ? 'asura-1' : ''}))}));
      await page.route(clusterPath,route => route.fulfill({
        json:{api_version:2,ok:true,data:{...deployed,busy:true,pools:partial}}
      }));
      await menu('pools').click();
      await streams.getByText('7/12 个分片已就绪').waitFor();
      await streams.getByText('创建中').waitFor();
      assert.deepEqual(await pools.locator('.pool-row b').allTextContents(),['streams','other']);
      assert.equal(await pools.getByText('未就绪').count(),1);
      await checkPoolColumns();
      await shot('pool-creating');
      await checkMobile();
      await language('en');
      await streams.getByText('7 of 12 partitions ready').waitFor();
      await checkPoolColumns();
      await shot('pool-creating-mobile-en');
      await language('zh-CN');
      await page.setViewportSize({width:1360,height:900});
      await page.unroute(clusterPath);
      await menu('instances').click();
      await page.locator('#processes-tab').waitFor();
      await pools.getByText('other').waitFor({state:'hidden'});
      await streams.getByText('创建中').waitFor();
    } finally {
      await pendingPool?.continue();
      await page.unroute(createPool);
    }
    await streams.getByText('已就绪',{exact:true}).waitFor({timeout:90000});
    await button('创建 Pool',pools).waitFor();
    assert.equal(await streams.count(),1);
    await button('查看分片').click();
    await modal.getByText('12 个分片，每片 3 副本').waitFor();
    assert.equal(await modal.locator('dt').count(),12);
    assert.equal(await modal.locator('dd span').filter({hasText:'Leader'}).count(),12);
    await shot('partitions');
    await button('知道了',modal).click();
    // The dialog restores focus to its trigger when the exit animation ends.
    await page.locator('.snowui-dialog').waitFor({state:'detached'});
    assert.equal(await panelTop(),runningTop);
    assert.equal(await height('.toolbar .search .snowui-input'),28);
    assert.equal(await height('.toolbar'),44);
    assert.equal(await height('.toolbar .picker .snowui-button'),24);
    assert.equal(await height('.progress .snowui-chip'),20);
    assert.equal(await height('.process-table .menu button'),24);
    assert.equal(await row('asura-1').locator('.menu button').getAttribute('aria-label'),'更多操作 · asura-1');
    assert.equal(await height('.metadata button'),24);
    await shot('running');
    const health = page.locator('#health');
    assert.equal(await health.innerText(),'全部状态');
    await health.focus();
    await page.keyboard.press('Enter');
    await page.keyboard.press('ArrowDown');
    await page.waitForResponse(response => response.url().endsWith('/api/v1/clusters/dev'));
    assert.equal(await health.getAttribute('aria-expanded'),'true');
    assert.equal(await page.getByRole('option',{selected:true}).innerText(),'全部状态');
    await shot('select');
    await page.keyboard.press('Escape');
    assert.equal(await selected(health),'');
    assert(await health.evaluate(el => el === document.activeElement));
    await page.keyboard.press('Space');
    await page.keyboard.press('End');
    await page.keyboard.press('Enter');
    await page.locator('#no-match').waitFor();
    await shot('empty-filter');
    await button('查看全部进程').click();
    assert.equal(await selected(health),'');
    // A live PID with a missing heartbeat must stay visible under the error filter.
    await page.route(clusterPath,async route => {
      const response = await route.fetch();
      const json = await response.json();
      json.data.instances.find(i => i.id === 'asura-1').membership.online = false;
      await route.fulfill({response,json});
    });
    await choose(health,'error');
    await row('asura-1').getByText('心跳离线').waitFor();
    assert.equal(await height('.process-table tbody tr:visible'),40);
    await button('asura-1',row('asura-1')).click();
    await page.locator('#drawer-title').getByText('心跳离线').waitFor();
    await page.keyboard.press('Escape');
    await page.unroute(clusterPath);
    await button('清除筛选').click();
    await row('asura-1').getByText('运行中').waitFor();
    await button('查看详情').click();
    await page.locator('#drawer').getByText('执行步骤').waitFor();
    await shot('operation');
    await page.keyboard.press('Escape');
    assert(await button('查看详情').evaluate(el => el === document.activeElement));
    assert.equal(await panelTop(),runningTop);
    await page.locator('#query').fill('oni-1');
    const events = '**/clusters/dev/events?*';
    const unknown = 'future.' + 'x'.repeat(100) + '<b>name</b>';
    const longObject = 'node-'.repeat(50);
    await page.route(events,async route => {
      const response = await route.fetch();
      const json = await response.json();
      if (!new URL(route.request().url()).searchParams.has('limit')) return route.fulfill({response});
      const member = {source:'yama',instance:'oni-1',object:'oni:1',time_ms:Date.now(),received_ms:Date.now(),
        attributes:{role:'oni',node_id:1,endpoint:'127.0.0.1:8101'}};
      json.data.events.unshift({...member,id:'9002',kind:'pain.member.online',level:'success',
                                 trace_id:'ab'.repeat(16),span_id:'cd'.repeat(8)},
                               {...member,id:'9001',kind:'pain.member.offline',level:'warning'},
                               {...member,id:'9000',kind:unknown,object:longObject,level:'info'});
      await route.fulfill({response,json});
    });
    await page.getByRole('tab',{name:'事件'}).click();
    await page.locator('.event-table').waitFor();
    await page.locator('.event-table').getByText('已创建 Pool').waitFor();
    await button('成员心跳超时').click();
    await page.locator('#drawer').getByText('oni:1').waitFor();
    await page.keyboard.press('Escape');
    await button('成员心跳已恢复').click();
    for (const field of ['Yama','pain.member.online','127.0.0.1:8101','ab'.repeat(16),'cd'.repeat(8)]) {
      await page.locator('#drawer').getByText(field,{exact:true}).waitFor();
    }
    await page.keyboard.press('Escape');
    if (workers.length) {
      await button('远程 pctl-daemon 已升级').click();
      await page.locator('#drawer').getByText(/backups\/upgrade-/).waitFor();
      await shot('upgrade-event');
      await page.keyboard.press('Escape');
    }
    await shot('events');
    assert.equal(await height('.event-table tr[data-id="9000"]'),40);
    await checkMobile();
    assert.equal(await height('.event-table tr[data-id="9000"]'),await height('.event-table tr[data-id="9001"]'));
    await button(unknown).click();
    await page.locator('#drawer').getByText(longObject,{exact:true}).waitFor();
    await page.locator('#drawer').getByText(unknown,{exact:true}).first().waitFor();
    await page.keyboard.press('Escape');
    await shot('mobile-events');
    await language('en');
    await button('Member heartbeat timed out').waitFor();
    await button('Member heartbeat recovered').waitFor();
    await language('zh-CN');
    await page.unroute(events);
    await page.setViewportSize({width:1440,height:960});
    // Resolve an older filter last. Its result must never replace the newer selection.
    const levelOnly = url => url.pathname.endsWith('/dev/events') &&
      url.searchParams.get('level') === 'success' && !url.searchParams.has('instance');
    let release;
    const delayed = new Promise(resolve => { release = resolve; });
    await page.route(levelOnly,async route => { await delayed; await route.continue(); },{times:1});
    await Promise.all([
      page.waitForRequest(req => levelOnly(new URL(req.url()))),
      choose(page.locator('#level'),'success'),
    ]);
    assert.equal(await page.locator('.event-table:visible').count(),0);
    await choose(page.locator('#instance'),'asura-1');
    await page.locator('#matches').filter({hasText:/^1 条事件$/}).waitFor();
    const lateResponse = page.waitForResponse(res => levelOnly(new URL(res.url())));
    release();
    await lateResponse;
    await settle();
    assert.equal(await page.locator('tr[data-key]:visible').count(),1);
    const event = page.locator('tr[data-key]:visible button');
    await event.click();
    await page.locator('#drawer').getByText('操作详情').waitFor();
    await page.keyboard.press('Escape');
    assert(await event.evaluate(el => el === document.activeElement));
    await page.locator('#events-tab').press('ArrowLeft');
    assert.equal(await page.locator('#query').inputValue(),'oni-1');
    // Switching tabs draws the cached timeline before fetching it again.
    await Promise.all([
      page.waitForResponse(events),
      page.locator('#processes-tab').press('ArrowRight'),
    ]);
    assert.equal(await selected(page.locator('#instance')),'asura-1');
    assert.equal(await selected(page.locator('#level')),'success');
    await page.locator('#events-tab').press('ArrowRight');
    const samples = page.locator('#results .charts figcaption small');
    assert.deepEqual(await samples.allInnerTexts(), ['示例数据','示例数据']);
    assert.equal(await page.getByRole('tabpanel').getAttribute('aria-labelledby'),'monitoring-tab');
    assert.equal(await page.locator('#query, .instances .refresh').count(),0);
    await shot('monitoring');
    const donut = page.locator('.donut > svg');
    assert.deepEqual(await donut.locator('use').evaluateAll(nodes => nodes.map(n => n.getAttribute('href'))),
      ['/donut-2b.svg#Frame','/donut-2a.svg#Frame']);
    assert.equal(await height('.storage .donut'),120);
    assert.equal(await height('.throughput'),277);
    await donut.hover({position:{x:16,y:55}});
    await page.getByText('40.2%',{exact:true}).waitFor();
    await page.waitForFunction(() => getComputedStyle(document.querySelector('.snowui-tooltip-foreground')).opacity === '1');
    await shot('capacity');
    await page.mouse.move(0,0);
    await page.locator('.slice.used').focus();
    await page.getByText('59.8%',{exact:true}).waitFor();
    await page.keyboard.press('Escape');
    await page.getByText('59.8%',{exact:true}).waitFor({state:'hidden'});
    await checkMobile();
    assert.equal(await height('.throughput'),261);
    assert.equal(await height('.storage'),180);
    await shot('mobile-monitoring');
    await language('en');
    await checkMobile();
    await shot('mobile-monitoring-en');
    await page.setViewportSize({width:1440,height:960});
    await page.waitForResponse(r => r.url().endsWith('/clusters/dev'));
    assert.deepEqual(await samples.allInnerTexts(), ['Sample data','Sample data']);
    await shot('monitoring-en');
    await language('zh-CN');
    await page.locator('#monitoring-tab').press('ArrowLeft');
    assert.equal(await selected(page.locator('#level')),'success');
    await button('清除筛选').click();
    await page.route(events, route => route.fulfill({status:503}));
    await button('立即刷新').click();
    await page.getByText('无法加载事件').waitFor();
    await button('操作历史').click();
    await page.locator('.operation-row').first().waitFor();
    await page.keyboard.press('Escape');
    await page.unroute(events);
    await button('重试').click();
    await page.locator('.event-error').waitFor({state:'hidden'});
    await page.locator('.event-table').waitFor();
    await page.getByRole('tab',{name:'进程管理'}).click();
    await page.locator('#query').fill('');
    await processAction('重启','yama-1');
    await modal.getByText(/暂时中断 Pool 路由查询/).waitFor();
    assert(await button('确认操作',modal).isDisabled());
    await button('取消',modal).click();
    await button('yama-1',row('yama-1')).click();
    await page.waitForFunction(() => document.querySelector('#output')?.textContent.includes('registered node'));
    await button('暂停刷新').click();
    await page.locator('#filter').fill('registered node');
    assert.equal((await page.locator('#output').textContent()).split('\n').length, 4);
    await shot('logs');
    await page.getByRole('tab',{name:'标准输出'}).click();
    await page.keyboard.press('Escape');
    await page.locator('#drawer').waitFor({state:'hidden'});
    await choose(page.locator('#role'),'asura');
    assert.equal(await page.locator('tr[data-key]:visible').count(),3);
    await page.locator('#query').fill('asura-3');
    assert.equal(await page.locator('tr[data-key]:visible').count(),1);
    await language('en');
    assert.equal(await page.getByRole('searchbox').inputValue(), 'asura-3');
    assert.equal(await selected(page.getByRole('combobox', {name:'Filter by role'})), 'asura');
    assert.equal(await page.locator('tr[data-key]:visible').count(),1);
    assert.doesNotMatch(await page.locator('main').innerText(), /\p{Script=Han}/u);
    await checkMobile();
    await shot('mobile-filter-en');
    await page.setViewportSize({width:1440,height:960});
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
    await processAction('Logs','asura-3');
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
    await choose(page.locator('#role'),'');
    await shot('running-en');
    await processAction('Restart','yama-1');
    await modal.getByText(/yama-1 in dev will temporarily interrupt pool route lookups/).waitFor();
    assert(await button('Confirm',modal).isDisabled());
    await button('Cancel',modal).click();
    await language('zh-CN');
    await processAction('停止','asura-2');
    await confirm();
    await status('部分运行');
    await processAction('停止','asura-3');
    await modal.getByText(/多数派/).waitFor();
    assert(await button('确认操作',modal).isDisabled());
    await shot('confirm');
    await button('取消',modal).click();
    await language('en');
    await processAction('Stop','asura-3');
    await modal.getByText(/12 partitions will lose Raft quorum/).waitFor();
    await shot('confirm-en');
    await button('Cancel',modal).click();
    await language('zh-CN');
    await processAction('启动','asura-2');
    await status('运行中');
    await processAction('重启','oni-1');
    await modal.getByText(/内存数据/).waitFor();
    await confirm('oni-1');
    await page.waitForFunction(() => document.querySelector('#toast')?.textContent.includes('重启完成'));
    assert.equal(await page.locator('#toast svg[aria-hidden=true]').count(),1);
    assert.equal(await height('#toast .snowui-toast'),36);
    // The history control is the only icon in the progress panel.
    assert.equal(await page.locator('.progress [data-action="history"] svg').count(),1);
    assert.equal(await page.locator('.progress svg').count(),1);
    await shot('notification');
    const before = await clusters('/dev');
    assert.equal(before.endpoint.split(':')[0],first.host);
    assert.equal(before.instances.find(i => i.id === 'asura-3').endpoint.split(':')[0],second.host);
    sdk(before,true);
    await button('扩容').click();
    await preview.locator('.machine[data-locked]').nth(1).waitFor();
    assert.equal(await preview.locator('.machine[data-locked] button').count(),0);
    await machine(third);
    assert(await page.locator('#toast').isHidden());
    await shot('scale-machines');
    await checkMobile();
    await shot('mobile-machines');
    await page.setViewportSize({width:1440,height:960});
    await button('准备机器并继续',modal).click();
    if (workers.length) {
      const approval = page.locator('#confirmation');
      await button('升级并继续准备',approval).waitFor();
      await shot('scale-prepare-upgrade');
      await page.keyboard.press('Escape');
      await approval.waitFor({state:'hidden'});
      assert(await modal.locator('#roles-step').isHidden());
      assert.equal(await remote.inputValue(),third.host + ':' + third.port);
      await button('准备机器并继续',modal).click();
      await button('升级并继续准备',approval).click();
    }
    await button('添加并启动',modal).click();
    await modal.getByText(/请至少新增/).waitFor();
    const local = modal.locator('input[name="asura-hosts"][value="0"]');
    await local.check();
    const add = modal.locator('#role-asura .quantity .snowui-input-stepper button').first();
    assert(await add.isEnabled());
    await add.click();
    assert.equal(await modal.locator('#summary').textContent(),'1 Yama · 5 Asura · 1 Oni');
    await modal.locator('[name="asura-count-0"]').fill('1');
    await modal.locator('[name="asura-4"]').fill(String(before.instances[0].port));
    await button('添加并启动',modal).click();
    await modal.getByText(/不能使用同一个端口/).waitFor();
    await local.uncheck();
    for (const role of ['asura','oni']) {
      await roleTab(role).click();
      await modal.locator(`input[name="${role}-hosts"][value="2"]`).check();
    }
    await roleTab('asura').click();
    assert.equal(await modal.locator('#summary').textContent(),'1 Yama · 4 Asura · 2 Oni');
    if (workers.length) {
      await roleTab('oni').click();
      await modal.locator('[name="oni-2"]').fill(String(await port()));
      await roleTab('asura').click();
    }
    const asuraPort = workers.length ? await port() : 18501;
    await modal.locator('[name="asura-4"]').fill(String(asuraPort));
    await shot('scale-roles');
    if (workers.length) {
      // A later change still needs its own approval when saving.
      workers[1].daemon('stop');
      appendFileSync(workers[1].program,'changed after preparation');
      workers[1].daemon('start');
    }
    await button('添加并启动',modal).click();
    if (workers.length) {
      const approval = page.locator('#confirmation');
      await button('升级并扩容',approval).waitFor();
      await shot('scale-upgrade');
      await button('取消',approval).click();
      await approval.waitFor({state:'hidden'});
      assert(await modal.isVisible());
      assert.equal(await modal.locator('[name="asura-4"]').inputValue(),String(asuraPort));
      assert.equal((await clusters('/dev')).instances.length,before.instances.length);
      await button('添加并启动',modal).click();
      await button('升级并扩容',approval).click();
    }
    await modal.waitFor({state:'hidden', timeout:120000});
    await page.locator('h1 .badge').filter({hasText:/扩容中|运行中/}).waitFor();
    await row('asura-4').locator('.health[title*="心跳正常"]').waitFor({timeout:120000});
    await row('oni-2').locator('.health[title*="心跳正常"]').waitFor();
    const after = await clusters('/dev');
    assert.equal(after.cluster_id,before.cluster_id);
    assert.equal(after.pools[0].id,before.pools[0].id);
    assert.equal(after.instances.find(i => i.id === 'asura-4').endpoint,third.host + ':' + asuraPort);
    assert(after.instances.find(i => i.id === 'asura-4').args.includes('--pain_asura_raft_snapshot_interval_s=60'));
    assert.equal(after.instances.find(i => i.id === 'oni-2').endpoint.split(':')[0],third.host);
    for (const old of before.instances) {
      assert.equal(after.instances.find(i => i.id === old.id).pid,old.pid);
    }
    await shot('expanded');
    sdk(after,false);
    if (workers.length) await machineUpgrades(after);
    console.log('Verified',after.cluster_id,after.core.version,after.instances.map(i => i.id + '@' + i.endpoint).join(', '));
    await page.locator('.brand').click();
    await page.locator('.cluster-name').waitFor();
    await page.locator('.menu button[aria-label=更多操作]').click();
    await option('复制配置').click();
    const copyName = 'payments-staging-east-1-replication-drill-202612'; // 48 characters
    await modal.locator('input[name=name]').fill(copyName);
    await button('创建副本',modal).click();
    await status('待部署');
    await language('en');
    await checkMobile();
    await shot('mobile-draft-en');
    await page.locator('.page-title .menu button').click();
    await option('Delete cluster').click();
    await modal.getByText(/permanently delete all configuration, data and logs/).waitFor();
    assert(await button('Confirm',modal).isDisabled());
    await button('Cancel',modal).click();
    await page.setViewportSize({width:1360,height:900});
    await language('zh-CN');
    await page.goto(url);
    await page.locator('.cluster-name').nth(1).waitFor();
    assert.equal(page.url(),url + '/#/');
    const metrics = page.locator('.metrics dd');
    assert.equal(await page.locator('.charts').count(),0);
    assert.deepEqual(await metrics.allTextContents(), ['2','1','1','7']);
    assert.equal(await height('.metrics .snowui-card'),108);
    assert.equal(await page.locator('.metrics .snowui-card').first().evaluate(n => getComputedStyle(n).borderRadius),'20px');
    await shot('list');
    await language('en');
    assert.deepEqual(await page.locator('.metrics dt').allTextContents(),
      ['Total clusters','Running clusters','Draft clusters','Running processes']);
    assert.deepEqual(await metrics.allTextContents(), ['2','1','1','7']);
    await shot('list-en');
    await checkMobile();
    assert.equal(await page.getByRole('link',{name:copyName}).getAttribute('title'),copyName);
    await shot('mobile-list-en');
    await language('zh-CN');
    await checkMobile();
    await shot('mobile-list');
    await page.locator('.cluster-name').filter({hasText:'dev'}).click();
    await status('运行中');
    await page.locator('.kpi[href$="/instances"]').first().click();
    await page.locator('#processes-tab').waitFor();
    await checkMobile();
    await shot('mobile');
    assert.equal(await height('.toolbar'),88);
    assert.equal(await height('.process-table .menu button'),36);
    await page.locator('.page-title .menu button').click();
    assert(await option('扩容').isVisible());
    await page.keyboard.press('Escape');
    assert(await page.locator('.page-title .menu button').evaluate(el => el === document.activeElement));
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
    await page.locator('#dash-nav a[href$="/overview"]').click();
    await page.locator('.kpi').first().waitFor();
    assert.deepEqual((await page.locator('.kpi strong').allInnerTexts()).map(n => n.trim()),['3','0 / 7','— / 6','—']);
    await page.locator('.page-title .menu button').click();
    await option('删除集群').click();
    await confirm('dev');
    await page.getByText('集群列表',{exact:false}).first().waitFor();
    assert.deepEqual(await metrics.allTextContents(), ['1','0','1','0']);
    assert.deepEqual((await clusters()).clusters.map(c => c.name),[copyName]);
    await page.locator('.cluster-name').filter({hasText:copyName}).click();
    await status('待部署');
    await page.locator('.page-title .menu button').click();
    await option('编辑配置').click();
    await button('准备机器并继续',modal).click();
    await choose(modal.locator('#template'),'2');
    await button('删除模板',modal).click();
    await button('取消',page.locator('#confirmation')).click();
    assert.equal(await selected(modal.locator('#template')),'2');
    await button('删除模板',modal).click();
    await button('确认操作',page.locator('#confirmation')).click();
    await modal.getByText(/模板已删除/).waitFor();
    await button('取消',modal).click();
    await page.locator('.page-title .menu button').click();
    await option('删除集群').click();
    await confirm(copyName);
    await page.getByText('还没有集群').waitFor();
    assert.deepEqual((await clusters()).clusters,[]);
    assert.deepEqual(errors,[]);
  } catch (e) {
    await shot('failure');
    for (const failure of failures) console.error(...failure);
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
      pctl('daemon','stop');
    }
    for (const worker of workers) worker.daemon('stop');
    rmSync(home,{recursive:true,force:true});
  }
  console.log('Browser lifecycle and cleanup passed.');
})().catch(error => { console.error(error); process.exitCode = 1; });
