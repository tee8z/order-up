'use strict';
const fs = require('node:fs');
const { spawn } = require('node:child_process');
const readline = require('node:readline');
const { setTimeout: delay } = require('node:timers/promises');
const { chromium } = require(process.env.ORDER_UP_PLAYWRIGHT_CORE);

class ReadinessError extends Error {}

async function runCriterion(browser, origin, steps, inspect) {
  const context = await browser.newContext({ serviceWorkers: 'block' });
  try {
    const page = await context.newPage();
    page.setDefaultTimeout(5000);
    await context.route('**/*', route => {
      if (new URL(route.request().url()).origin === origin) return route.continue();
      return route.abort();
    });
    for (const [index, step] of steps.entries()) {
      try {
        if ('open' in step) {
          const url = new URL(step.open, origin);
          if (url.origin !== origin) throw new Error('Unexpected origin');
          const response = await page.goto(url.href, {waitUntil:'domcontentloaded'});
          if (!response || !response.ok()) throw new Error('Navigation failed');
        } else if ('fill' in step) {
          await page.locator(step.fill).fill(step.value);
        } else if ('click' in step) {
          await page.locator(step.click).click();
        } else if ('expect_visible' in step) {
          await page.locator(step.expect_visible).waitFor({state:'visible'});
        } else if ('expect_text' in step) {
          const locator = page.locator(step.expect_text);
          await locator.waitFor({state:'visible'});
          const until = Date.now() + 5000;
          while ((await locator.innerText()).trim() !== step.value) {
            if (Date.now() >= until) throw new Error('Expected visible text did not appear');
            await delay(75);
          }
        } else {
          throw new Error('Unknown action');
        }
      } catch {
        return index + 1;
      }
    }
    if (inspect) {
      try {
        const node = page.locator(inspect);
        await node.waitFor({state:'visible'});
        return {step:0, text:(await node.innerText()).slice(0,1200)};
      } catch {
        return {step:steps.length + 1, error:'The requested element could not be inspected'};
      }
    }
    return 0;
  } finally {
    await context.close();
  }
}

async function main() {
  const interactive = process.argv[2] === 'review';
  const spec = JSON.parse(interactive ? process.argv[3] : fs.readFileSync(0,'utf8'));
  const url = new URL(spec.ready_url);
  // Only the private network namespace is shared. The app cannot see the driver's
  // process tree, temporary filesystem, or result channel.
  const server = spawn(process.env.ORDER_UP_BROWSER_APP,[url.port,...spec.start],
    {stdio:['ignore',2,2],env:{PATH:process.env.PATH}});
  let serverFailure;
  server.on('error', error => { serverFailure = error; });
  let browser;
  try {
    const deadline = Date.now() + 30_000;
    while (true) {
      if (serverFailure || server.exitCode !== null || server.signalCode !== null)
        throw new ReadinessError('App exited before readiness');
      try {
        const response = await fetch(url,{redirect:'manual',signal:AbortSignal.timeout(500)});
        const ready = response.ok;
        await response.body?.cancel();
        if (ready) break;
      } catch {}
      if (Date.now() >= deadline) throw new ReadinessError('App readiness timed out');
      await delay(150);
    }
    browser = await chromium.launch({headless:true,args:['--disable-dev-shm-usage']});
    if (interactive) {
      const lines = readline.createInterface({input:process.stdin,crlfDelay:Infinity});
      process.stdout.write(JSON.stringify({ready:true,origin:url.origin})+'\n');
      for await (const line of lines) {
        const command = JSON.parse(line);
        const canonical = command.op === 'check' && Object.hasOwn(spec.criteria,command.criterion);
        const steps = canonical ? spec.criteria[command.criterion] : command.steps;
        const result = await runCriterion(browser,url.origin,steps,command.inspect);
        process.stdout.write(JSON.stringify(typeof result === 'number' ? {step:result} : result)+'\n');
      }
      return;
    }
    const results = Object.create(null);
    for (const [name, steps] of Object.entries(spec.criteria)) {
      results[name] = await runCriterion(browser,url.origin,steps);
    }
    process.stdout.write(JSON.stringify(results));
  } finally {
    if (browser) await browser.close();
    server.kill('SIGKILL');
  }
}
main().catch(error => {console.error('Browser evaluation failed:',error.message);process.exitCode = error instanceof ReadinessError ? 2 : 1;});
