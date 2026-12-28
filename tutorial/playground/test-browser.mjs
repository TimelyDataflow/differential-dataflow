// Run against a local playground in a fresh browser context. See README.md.
import assert from 'node:assert/strict';
import { chromium } from 'playwright-core';

const browser = await chromium.launch({ channel: 'chrome' });
try {
  const page = await browser.newPage();
  page.setDefaultTimeout(5000);
  const errors = [];
  page.on('pageerror', e => errors.push(e.message));
  const text = (selector, value) => page.locator(selector).filter({hasText: new RegExp('^' + value + '$')}).waitFor();
  const scrub = t => page.locator('#time').evaluate((slider, t) => {
    slider.value = t;
    slider.dispatchEvent(new Event('input'));
  }, t);
  await page.goto((process.env.PLAYGROUND ?? 'http://localhost:8318/playground/') + '#sheet');
  await text('#address', 'E4');

  // Step submits its reading synchronously. Click before the worker can reply.
  await page.locator('td[data-node="39"]').evaluate(cell => {
    document.getElementById('next').click();
    cell.click();
  });
  await text('#address', 'C4');
  await page.locator('td[data-node="38"]').click();
  await text('#address', 'B4');
  await text('#step', 'Step 3 of 3');
  assert.equal(await page.textContent('.foot'), '');

  // Insert a selection, an edit and a key in the past, then replay the remaining clicks.
  await scrub(1);
  await text('#address', 'E4');
  await page.locator('td[data-node="39"]').click();
  await text('#address', 'C4');
  await page.keyboard.press('9');
  await page.keyboard.press('Enter');
  await text('#address', 'C5');
  await text('td[data-node="39"]', '9');
  await page.keyboard.press('ArrowRight');
  await text('#address', 'D5');
  await page.click('#play');
  await text('#step', 'Step 6 of 6');
  await text('#address', 'B4');
  await text('td[data-node="41"]', '1,620');

  // No text on the clipboard means no edit. Leave browser shortcuts alone.
  await page.locator('main').evaluate(root => {
    root.dispatchEvent(new ClipboardEvent('paste', {clipboardData:new DataTransfer(), bubbles:true}));
  });
  const allowed = await page.locator('main').evaluate(root =>
    root.dispatchEvent(new KeyboardEvent('keydown', {key:'F5', bubbles:true, cancelable:true})));
  assert(allowed);
  await page.locator('td[data-node="39"]').click();
  await text('#step', 'Step 7 of 7');
  await text('td[data-node="38"]', '2');

  // Pointer motion during Catch me's replay must leave the recording alone.
  await page.setViewportSize({width:1510, height:830});
  await page.selectOption('#project', 'catch');
  await page.locator('.runner').waitFor();
  await page.selectOption('#rate', '2');
  for (let i = 1; i <= 5; i++) {
    await page.locator('main').dispatchEvent('pointermove', {clientX:700+i, clientY:320});
    await text('#step', 'Step ' + i + ' of ' + i);
  }
  await scrub(0);
  await page.click('#play');
  await text('#step', 'Step 1 of 5');
  await page.locator('main').dispatchEvent('pointermove', {clientX:750, clientY:360});
  await text('#step', 'Step 5 of 5');
  await text('#play', 'Play');
  await page.click('#rewind');
  await text('#step', 'Step 0 of 0');
  await text('.runner', 'Catch me');

  // Put the button near the right edge. A resize while scrubbing should add one
  // measurement on returning to the end, leaving the recorded steps intact.
  const buttonBox = await page.locator('.runner').boundingBox();
  await page.locator('main').dispatchEvent('pointermove', {
    clientX:buttonBox.x + buttonBox.width / 2, clientY:buttonBox.y + buttonBox.height / 2
  });
  await text('.runner', 'Missed!');
  await scrub(0);
  await text('#step', 'Step 0 of 1');
  await page.setViewportSize({width:1000, height:830});
  await text('.runner', 'Catch me');
  await scrub(1);
  await text('#step', 'Step 2 of 2');
  await text('.runner', 'Missed!');
  assert(await page.locator('.runner').evaluate(async el => {
    await Promise.all(el.getAnimations().map(animation => animation.finished));
    return el.getBoundingClientRect().right <= el.parentElement.getBoundingClientRect().right;
  }));

  // A clock-driven project keeps running through clicks. Count every press in DDIR.
  await page.selectOption('#project', 'blank');
  await page.locator('[data-name="main::ink"] canvas').waitFor();
  await page.selectOption('#rate', '60');
  await page.fill('#text', `
    type Text = List(int);
    enum Html = Node (int, int, Text) | Attribute (Text, Text) | Label Text
              | Decimal float | Position (int, int);
    input event : ((), (int, int, Text, int, int));
    var prior : ((), int);
    let taps = event | map((k, (_, id, _, _, _)) -> (k, (id, 1) eq));
    let old = prior + (taps(k, _) * !prior(k, _) |- (k, 0));
    let total = taps(k, a) * old(k, b) |- (k, (a, b) add);
    set prior = total;
    output html = (total | map(_ -> (1, (0, 1, "button") inject Node)))
                + (total | map((_, n) -> (1, n to_float inject Decimal)));
  `);
  await page.selectOption('[data-input="event"]', 'host::event');
  const button = '.html button';
  await text(button, '0');
  for (let i = 1; i <= 25; i++) {
    await page.locator(button).click();
    await text(button, String(i));
  }
  assert.equal(await page.textContent('#play'), 'Pause');
  assert.equal(await page.textContent('.foot'), '');
  assert.equal(await page.textContent('#error'), '');
  assert.deepEqual(errors, []);
  console.log('the playground browser checks passed');
} finally {
  await browser.close();
}
