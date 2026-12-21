// Check the paper against the archived measurements before publishing it.
const { chromium } = require('playwright-core');
const assert = require('node:assert/strict');
const data = require('../../site/data.json');
const engines = ['delta', 'electric', 'supabase'];
const median = points => [...points].sort((a, b) => a - b)[1];
const numeric = text => Number(text.replaceAll(',', ''));

async function checkTable(page, selector, columns) {
  const expected = engines.flatMap(id => columns.map(([scope, key, precision]) =>
    Number(median(data[2000][id][scope][key]).toFixed(precision))));
  const cells = await page.locator(selector + ' td').allTextContents();
  assert.deepEqual(cells.map(numeric), expected, selector);
}

async function check() {
  const browser = await chromium.launch({executablePath: process.env.CHROME});
  try {
    const page = await browser.newPage({viewport: {width:1200, height:630}});
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    const base = 'http://127.0.0.1:8181/';
    await page.goto(base + 'cover.svg');
    assert.equal(await page.locator('polyline').count(), 3);
    await page.screenshot({path:'site/preview.png'});
    await page.goto(base);
    await page.waitForSelector('#values td');
    await checkTable(page, '#latency', ['status','move','batch'].map(key => [key,'p95',3]));
    await checkTable(page, '#resources', [['run','server_seconds',2],['run','server_mem',1],['run','mib',2]]);
    await page.evaluate(() => {
      for (const a of document.querySelectorAll('article a[href]')) {
        if (a.origin === location.origin) a.href = 'https://wikkiwk.github.io/deltasync/' + a.pathname.slice(1) + a.hash;
      }
    });
    const pdf = await page.pdf({
      path:'site/deltasync.pdf', format:'A4', preferCSSPageSize:true, tagged:true,
      displayHeaderFooter:true, headerTemplate:'<span></span>',
      footerTemplate:'<div style="width:100%;text-align:center;font:10pt serif"><span class="pageNumber"></span></div>'
    });
    assert.equal(pdf.toString('latin1').match(/\/Type\s*\/Page\b/g)?.length,3,'Unexpected pagination');
    for (const n of [100,1000,2000]) {
      await page.selectOption('#n',String(n));
      for (const c of ['status','move','batch','mix']) {
        await page.selectOption('#change', c);
        const expected = engines.flatMap(engine => {
          const points = data[n][engine][c].p95;
          return [...points, median(points)];
        });
        assert.deepEqual((await page.locator('#values td').allTextContents()).map(numeric), expected);
      }
    }
    await page.setViewportSize({width:360,height:800});
    const keys = await page.locator('#metric option').evaluateAll(opts => opts.map(o => o.value));
    for (const key of keys) {
      await page.selectOption('#metric',key);
      assert.equal(await page.locator('#values td').count(),12);
      assert.equal(await page.locator('#change').isDisabled(), key in data[2000].delta.run);
      assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),key);
    }
    await page.selectOption('#n','1000');
    await page.selectOption('#metric','bytes');
    await page.selectOption('#change','move');
    await page.goto(await page.locator('#share').getAttribute('href'));
    await page.reload();
    await page.waitForSelector('#values td');
    assert.equal(await page.inputValue('#n'),'1000');
    assert.equal(await page.inputValue('#change'),'move');
    assert.equal(await page.inputValue('#metric'),'bytes');
    assert.deepEqual(errors,[]);
  } finally { await browser.close(); }
}
check().catch(err => { console.error(err); process.exitCode=1; });
