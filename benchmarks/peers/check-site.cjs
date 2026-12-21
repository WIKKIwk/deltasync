// Exercise the published controls with the runner's Chrome before deploying.
const { chromium } = require('playwright-core');
const assert = require('node:assert/strict');
const data = require('../../site/data.json');
async function check() {
  const browser = await chromium.launch({executablePath: process.env.CHROME});
  try {
    const page = await browser.newPage({viewport: {width:1200, height:630}});
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    const base = 'http://127.0.0.1:8181/';
    await page.goto(base + 'cover.svg');
    await page.screenshot({path:'site/preview.png'});
    await page.goto(base);
    await page.locator('.track').first().waitFor();
    for (const n of [100,1000,2000]) {
      await page.click('[data-n="' + n + '"]');
      for (const c of ['status','move','batch','mix']) {
        await page.selectOption('#change', c);
        const expected = ['delta','electric','supabase'].map(engine => {
          const median = [...data[n][engine][c].p95].sort((a,b)=>a-b)[1];
          return median.toLocaleString('en-US',{maximumFractionDigits:3}) + ' ms';
        });
        assert.deepEqual(await page.locator('.label strong').allTextContents(), expected);
      }
    }
    await page.setViewportSize({width:360,height:800});
    await page.click('summary');
    const keys = await page.locator('#metric option').evaluateAll(opts => opts.map(o=>o.value));
    for (const key of keys) {
      await page.selectOption('#metric',key);
      assert.equal(await page.locator('#values td').count(),9);
      assert(await page.evaluate(()=>document.documentElement.scrollWidth <= innerWidth), key);
    }
    await page.selectOption('#metric','bytes');
    await page.selectOption('#change','move');
    await page.reload();
    await page.locator('.track').first().waitFor();
    assert.equal(await page.inputValue('#change'),'move');
    assert.equal(await page.inputValue('#metric'),'bytes');
    assert.deepEqual(errors,[]);
  } finally { await browser.close(); }
}
check().catch(err => { console.error(err); process.exitCode=1; });
