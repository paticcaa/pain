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
  async function check(name) {
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width, name);
    const language = await page.locator('html').getAttribute('lang');
    if (screenshots) {
      const path = join(screenshots, `${language === 'en' ? 'en' : 'cn'}-${width}-${name}.png`);
      await page.screenshot({path, fullPage: name === 'home'});
    }
  }
  await page.goto(site + (en ? 'en/' : ''));
  await check('home');
  assert.match(await page.locator('.language').innerText(), en ? /中文/ : /EN|English/);
  for (const [path, name] of [
    ['deployment/', 'deployment'], ['pools/', 'pools'], ['sdk/', 'sdk'], ['sdk/cpp/', 'example']
  ]) {
    await page.locator(`.guides a[href$="${path}"]`).click();
    await page.waitForURL(site + prefix + path);
    await check(name);
    await page.locator('.brand').click();
    await page.waitForURL(site + (en ? 'en/' : ''));
  }
  await page.locator('.actions a').last().click();
  await page.waitForURL(site + prefix + 'sdk/cpp/api/');
  await check('api');
  const signature = page.locator('#filesystemcreate + pre');
  const declaration = await signature.locator('code').textContent();
  await signature.locator('button').click();
  await page.waitForFunction(() => document.getElementById('feedback').textContent);
  assert.equal(await page.evaluate(() => navigator.clipboard.readText()), declaration.trimEnd());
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
  await page.locator('.brand').click();
  await page.waitForURL(site + (en ? '' : 'en/'));
  await page.locator('#search-button').click();
  await page.locator('#search input').fill(en ? '部署' : 'deploy');
  await page.waitForSelector('.results a');
  await page.keyboard.press('Escape');
  assert.equal(await page.locator('#search').isVisible(), false);
  assert.deepEqual(errors, []);
  await page.close();
  console.log(prefix, width, 'OK');
}

async function main() {
  if (screenshots) mkdirSync(screenshots, {recursive:true});
  const browser = await chromium.launch({executablePath:process.env.DOCS_BROWSER_EXECUTABLE});
  try {
    for (const width of [1440, 390, 768, 320]) {
      for (const en of [false, true]) await verify(browser, width, en);
    }
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
