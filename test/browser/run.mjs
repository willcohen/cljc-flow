// Copyright (c) 2026 Will Cohen
//
// Part of cljc-flow, under the Eclipse Public License 1.0.
// See LICENSE for license information.
// SPDX-License-Identifier: EPL-1.0

// Run the channel suites of cljc-flow in a browser. Serve the repo root and
// load smoke.html in headless Chromium, one page for each suite, because the
// state of cljs.test is global to a page. Then read the cljs.test summary of
// each suite from the console.
import { createServer } from 'http';
import { readFile } from 'fs/promises';
import { join, extname, dirname } from 'path';
import { fileURLToPath } from 'url';
import { chromium } from 'playwright';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, '..', '..');
const MIME = { '.html': 'text/html', '.js': 'text/javascript', '.mjs': 'text/javascript', '.json': 'application/json' };

const server = createServer(async (req, res) => {
  const url = new URL(req.url, 'http://localhost');
  try {
    const body = url.pathname === '/'
      ? await readFile(join(HERE, 'smoke.html'))
      : await readFile(join(ROOT, url.pathname));
    res.writeHead(200, { 'content-type': MIME[extname(url.pathname)] || 'text/html' });
    res.end(body);
  } catch {
    res.writeHead(404); res.end('not found: ' + url.pathname);
  }
});

await new Promise(r => server.listen(0, r));
const port = server.address().port;

const SUITES = ['channel_test', 'upstream_buffer_test', 'upstream_async_test'];

const browser = await chromium.launch();
let green = true;
for (const suite of SUITES) {
  const page = await browser.newPage();
  const lines = [];
  page.on('console', m => lines.push(m.text()));
  page.on('pageerror', e => lines.push('PAGEERROR ' + e));

  const done = page.waitForEvent('console', {
    predicate: m => /failures|LOAD ERROR/.test(m.text()),
    timeout: 60000,
  });
  await page.goto(`http://localhost:${port}/?suite=${suite}`);
  await done.catch(() => {});
  await page.close();

  console.log(lines.join('\n'));
  green = green && lines.some(l => /^0 failures, 0 errors/.test(l));
}
await browser.close();
server.close();

console.log(green ? 'BROWSER SMOKE: PASS' : 'BROWSER SMOKE: FAIL');
process.exit(green ? 0 : 1);
