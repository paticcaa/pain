// Serve only the built tree under the Pages project path, without contacting GitHub.
const assert = require('node:assert/strict');
const {existsSync, mkdirSync} = require('node:fs');
const {join} = require('node:path');
const {chromium} = require('playwright');

const site = 'https://paticcaa.github.io/pain/';
const screenshots = process.env.DOCS_SCREENSHOTS;

async function verify(browser, width, en) {
  const page = await browser.newPage({viewport: {width, height: 920}, permissions: ['clipboard-read', 'clipboard-write']});
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.route('**/*', route => {
    const url = route.request().url();
    if (url.startsWith(site)) {
      const file = join('output/docs', url.slice(site.length), url.endsWith('/') ? 'index.html' : '');
      if (existsSync(file)) return route.fulfill({path: file});
    }
    errors.push('Missing resource ' + url);
    return route.abort();
  });
  const prefix = en ? 'en/' : 'cn/';
  const links = selector => page.locator(selector).evaluateAll(items => items.map(link => link.href));
  async function check(name) {
    await page.evaluate(() => Promise.all([document.fonts.ready, ...Array.from(document.images, img => img.decode())]));
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width, name);
    const language = await page.locator('html').getAttribute('lang');
    assert.equal(await page.locator('.languages [aria-current]').getAttribute('lang'), language);
    const active = page.locator('.examples input:checked + label, .links [aria-current], .outline [aria-current]');
    assert.ok(await active.evaluateAll(items => {
      const ink = getComputedStyle(document.body).color;
      return items.length && items.every(item => getComputedStyle(item).color === ink);
    }), name);
    // Inline links must remain distinguishable without a separate accent color.
    const linksInText = page.locator('article p a:not(:has(img)), article .source');
    assert.ok(await linksInText.evaluateAll(items =>
      items.every(link => getComputedStyle(link).textDecorationLine === 'underline')), name);
    const base = site + (language === 'en' ? 'en/' : 'cn/');
    const featured = ['quickstart/', 'deployment/', 'sdk/'].map(path => base + path);
    assert.deepEqual(await links('.bar > a.wide:not(.github)'), [...featured, base + 'sdk/cpp/api/']);
    if (name === 'home') {
      assert.ok(await page.locator('.hero input[type=search]').isVisible());
      assert.deepEqual(await links('.featured a'), featured);
      const guides = await links('.featured a, .guides a');
      assert.deepEqual(guides.sort(), (await links('.menu section a')).sort());
      assert.ok(await page.locator('.featured a').evaluateAll(items => items.every(link => {
        const img = link.querySelector('img');
        return img?.alt === '' && img.naturalWidth > 0 &&
          link.querySelector('strong').innerText && link.querySelector('.summary').innerText;
      })));
    }
    if (['deployment', 'pools'].includes(name)) {
      assert.ok(await page.locator('main img').evaluateAll(images =>
        images.length && images.every(img => img.alt && img.naturalWidth > 0)), name);
    }
    if (['guide', 'deployment', 'pools', 'example'].includes(name)) {
      const folder = language === 'en' ? '/images/rinne/en/' : '/images/rinne/cn/';
      assert.ok(await page.locator('article a > img').evaluateAll((images, folder) =>
        images.length && images.every(img => img.alt && img.src.includes(folder) && img.src === img.parentNode.href),
        folder), name);
      const results = page.locator('.command-output');
      assert.ok(await results.count(), name);
      assert.equal(await results.locator('button').count(), 0);
      assert.equal(await results.first().locator('span').innerText(), language === 'en' ? 'Output excerpt' : '输出节选');
      assert.equal(await page.locator('.code-block:has(.language-bash) + .command-output').count(), await results.count());
      assert.ok(await results.locator('.language-output').evaluateAll(items =>
        items.every(code => code.parentNode.scrollWidth <= code.parentNode.clientWidth)), name);
    }
    if (name === 'sdk' || name === 'guide') {
      const steps = page.locator('.flow code');
      assert.equal(await steps.count(), 3);
      assert.ok(await steps.evaluateAll(items => items.every(item =>
        item.clientHeight < 2 * parseFloat(getComputedStyle(item).lineHeight) && item.scrollWidth <= item.clientWidth)));
    }
    if (screenshots) {
      const path = join(screenshots, `${language === 'en' ? 'en' : 'cn'}-${width}-${name}.png`);
      await page.screenshot({path, fullPage: name === 'home'});
    }
  }
  async function checkCopy(block) {
    const source = await block.locator('code').textContent();
    await block.locator('button').click();
    await page.waitForFunction(() => document.getElementById('feedback').textContent);
    assert.equal(await page.evaluate(() => navigator.clipboard.readText()), source.trimEnd());
  }
  async function checkHighlight(code, language) {
    assert.equal(await code.getAttribute('class'), 'language-' + language);
    const colors = await code.evaluate(el => new Set(Array.from(el.children, token => getComputedStyle(token).color)).size);
    assert.ok(colors > 1, language);
  }
  await page.goto(site + (en ? 'en/' : ''));
  await check('home');
  assert.match(await page.locator('.language').innerText(), en ? /中文/ : /EN|English/);
  const example = page.locator('.examples .code-block:visible');
  for (const language of ['cpp', 'bash', 'cmake']) {
    if (language !== 'cpp') await page.locator(`label[for="${language}"]`).click();
    await checkHighlight(example.locator('code'), language);
    assert.equal(await page.locator('.examples').evaluate(el =>
      getComputedStyle(el, '::before').content !== 'none'), language === 'bash');
    if (screenshots && language === 'bash') {
      await page.locator('.examples').screenshot({path: join(screenshots, `${en ? 'en' : 'cn'}-${width}-bash.png`)});
    }
  }
  await page.keyboard.press('ArrowLeft');
  assert.match(await example.innerText(), /pctl version/);
  await checkCopy(example);
  for (const [path, name] of [
    ['deployment/', 'deployment'], ['pools/', 'pools'], ['sdk/', 'sdk'], ['sdk/cpp/', 'example']
  ]) {
    await page.locator(`main a[href$="${path}"]`).click();
    await page.waitForURL(site + prefix + path);
    await check(name);
    if (name === 'deployment' && !en) {
      await checkHighlight(page.locator('.language-json'), 'json');
      const blocks = page.locator('.language-text');
      assert.match(await blocks.filter({hasText: 'pctl-control'}).textContent(), /HTTP.*pctl-daemon/);
      assert.match(await blocks.filter({hasText: '$PCTL_HOME/'}).textContent(), /packages\/<sha256>\//);
      const details = page.locator('article details:not(.local-toc)').first();
      await details.locator('summary').click();
      assert.ok(await details.locator('p').first().isVisible());
    }
    await page.locator('.brand').click();
    await page.waitForURL(site + (en ? 'en/' : ''));
  }
  await page.locator('main a[href$="sdk/cpp/api/"]').click();
  await page.waitForURL(site + prefix + 'sdk/cpp/api/');
  await check('api');
  const signature = page.locator('#filesystemcreate + .code-block');
  assert.equal(await signature.locator('.code-bar').innerText(), 'C++');
  await checkCopy(signature);
  await page.keyboard.press('/');
  await page.locator('#search input').fill('open_pool');
  await page.waitForSelector('.results a');
  await page.keyboard.press('ArrowDown');
  await page.keyboard.press('Enter');
  await page.waitForURL('**/api/#filesystemopen_pool');
  assert.equal(await page.locator('#search').isVisible(), false);
  await page.locator('.language').click();
  await page.waitForURL(site + (en ? 'cn/' : 'en/') + 'sdk/cpp/api/#filesystemopen_pool');
  if (width <= 740) {
    await page.locator('.menu summary').click();
    await page.locator('.menu a').first().click();
  } else {
    await page.locator('.reader .links a').first().click();
  }
  await page.waitForURL('**/quickstart/');
  await check('guide');
  const terminal = page.locator('.code-block:has(+ .command-output)').first();
  assert.ok(await terminal.evaluate(block => {
    const title = block.querySelector('.code-bar span').getBoundingClientRect();
    const box = block.getBoundingClientRect();
    const output = block.nextElementSibling;
    return Math.abs(title.left + title.right - box.left - box.right) < 1 &&
      box.bottom === output.getBoundingClientRect().top &&
      getComputedStyle(block).backgroundColor === getComputedStyle(output).backgroundColor;
  }));
  assert.doesNotMatch(await terminal.locator('code').textContent(), /^\$/);
  await checkCopy(terminal);
  const result = page.locator('details:has(img)');
  await result.locator('summary').click();
  assert.ok(await result.locator('img').isVisible());
  await page.locator('.flow a').last().click();
  assert.match(await page.locator('h2:target').innerText(), /stream/i);
  await page.locator('.brand').click();
  await page.waitForURL(site + (en ? '' : 'en/'));
  const query = page.locator('#search input');
  await page.keyboard.press('/');
  assert.ok(await query.evaluate(el => el === document.activeElement));
  await query.pressSequentially('/db/t042/wal');
  assert.equal(await query.inputValue(), '/db/t042/wal');
  await page.waitForSelector('.results a');
  await page.keyboard.press('Escape');
  assert.equal(await page.locator('.matches').isVisible(), false);
  await query.click();
  await query.fill('open_pool');
  await page.waitForSelector('.results a[href$="#filesystemopen_pool"]');
  await page.keyboard.press('Enter');
  await page.waitForURL('**/api/#filesystemopen_pool');
  await page.locator('.language').click();
  await page.waitForURL(site + prefix + 'sdk/cpp/api/#filesystemopen_pool');
  await page.locator('#search-button').click();
  await page.locator('#search input').fill(en ? 'deploy' : '部署');
  await page.waitForSelector('.results a');
  await page.keyboard.press('Escape');
  assert.equal(await page.locator('dialog').isVisible(), false);
  assert.deepEqual(errors, []);
  await page.close();
  console.log(prefix, width, 'OK');
}

async function main() {
  if (screenshots) mkdirSync(screenshots, {recursive:true});
  const browser = await chromium.launch({executablePath:process.env.DOCS_BROWSER_EXECUTABLE});
  try {
    for (const width of [1440, 390, 768, 320, 1121]) {
      for (const en of [false, true]) await verify(browser, width, en);
    }
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
