import { readFileSync } from 'node:fs';
import type { Page } from '@playwright/test';
import { expect, test } from '@playwright/test';

declare global {
  interface Window {
    __csp?: string[];
  }
}

const token = 'a'.repeat(64);
const fixture = (name: string) => JSON.parse(readFileSync(new URL('../fixtures/' + name, import.meta.url), 'utf8'));
const failedRun: string = fixture('run-failed.json').id;
const policy: { page: string; placeholder: string } = fixture('csp.json');

// watch collects what fails the smoke: a securitypolicyviolation, a request off the origin, a console or page error,
// and a response of 400 or over.
async function watch(page: Page, baseURL: string) {
  const offOrigin: string[] = [];
  const errors: string[] = [];
  page.on('request', (r) => {
    if (!r.url().startsWith(baseURL)) {
      offOrigin.push(r.url());
    }
  });
  page.on('console', (m) => {
    if (m.type() === 'error') {
      errors.push(m.text());
    }
  });
  page.on('pageerror', (e) => errors.push(e.message));
  page.on('response', (r) => {
    if (r.status() >= 400) {
      errors.push(r.status() + ' ' + r.url());
    }
  });
  await page.addInitScript(() => {
    window.__csp = [];
    document.addEventListener('securitypolicyviolation', (e) => {
      window.__csp!.push(e.violatedDirective + ' ' + e.blockedURI + ' ' + e.sourceFile + ':' + e.lineNumber);
    });
  });
  return async () => {
    expect(await page.evaluate(() => window.__csp)).toEqual([]);
    expect(offOrigin).toEqual([]);
    expect(errors).toEqual([]);
  };
}

// The page under its policy: the map, a push drawer, a popover, the transcript, the prompt and an overlay flyout each
// render without a securitypolicyviolation and without a request off the origin. The four style injectors each show up
// here: a drawer and the colour-mode class through EUI's caches, the popover's focus trap through
// react-remove-scroll-bar, the overlay's mask through the package-default @emotion/css.
test('the page renders every surface under its Content-Security-Policy', async ({ page, baseURL }) => {
  const check = await watch(page, baseURL!);

  const response = await page.goto('/#t=' + token);
  // The policy served is the Go server's, from its own constants through the fixture.
  expect(response!.headers()['content-security-policy']).toMatch(new RegExp('^' + policy.page.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(policy.placeholder, '[A-Za-z0-9+/=]{24}') + '$'));
  await expect(page).toHaveURL(baseURL + '/');
  const nomad = page.getByRole('button', { name: 'Receiver nomad-1' });
  await expect(nomad).toBeVisible();
  const slots = nomad.locator('progress');
  await expect(slots).toHaveAttribute('value', '2');
  await expect(slots).toHaveAttribute('max', '3');
  await expect(page.getByText('Live', { exact: true })).toBeVisible();

  // A push drawer, with the map scaled to the space left: no sideways scroll at 1280 px.
  await page.getByRole('button', { name: 'Receiver nomad-1' }).click();
  await expect(page.getByRole('heading', { name: 'Receiver nomad-1' })).toBeVisible();
  await expect(page.getByText('gated: draining').first()).toBeVisible();
  const noSidewaysScroll = () => page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth);
  expect(await noSidewaysScroll()).toBe(true);
  await page.setViewportSize({ width: 1024, height: 800 });
  await expect(page.getByRole('button', { name: 'Receiver nomad-1' })).toBeVisible();
  expect(await noSidewaysScroll()).toBe(true);
  await page.setViewportSize({ width: 1280, height: 900 });

  // A popover with a focus trap.
  await page.getByRole('button', { name: 'Info' }).click();
  await expect(page.getByText('Runs dropped', { exact: true })).toBeVisible();
  await expect(page.getByText('each status arrives')).toHaveCount(0);
  await page.keyboard.press('Escape');

  // The run list, a run and its transcript.
  await page.getByRole('button', { name: /^Runs \(/ }).click();
  await expect(page.getByRole('heading', { name: 'Runs' })).toBeVisible();
  await page.getByRole('row', { name: new RegExp(failedRun.slice(0, 16)) }).click();
  await expect(page.getByText(failedRun, { exact: true })).toBeVisible();
  await expect(page.getByText('agent exited with status 1', { exact: false }).first()).toBeVisible();
  await page.getByRole('tab', { name: 'Transcript' }).click();
  await expect(page.getByText('Starting again: running the integration tests.')).toBeVisible();
  await expect(page.getByText('[redacted:Zm9vYmFyYmF6cXV4]')).toBeVisible();
  await expect(page.getByRole('separator')).toContainText('attempt 2 on nomad-1 continues from here');
  await page.getByRole('tab', { name: 'Prompt' }).click();
  await expect(page.getByText('Run make integration before you finish.', { exact: false })).toBeVisible();
  await expect(page.getByText('fixtures/dump.sql 45.8 MiB', { exact: true })).toBeVisible();
  await expect(page.getByText('40.0 KiB, 89 B shown', { exact: true })).toBeVisible();

  // An overlay flyout with its mask.
  await page.getByRole('button', { name: 'Widen' }).click();
  await expect(page.locator('.euiOverlayMask')).toBeVisible();
  await page.getByRole('tab', { name: 'Trace' }).click();
  await page.getByRole('button', { name: 'Load trace' }).click();
  await expect(page.getByRole('button', { name: /^task\.claim, receiver/ })).toBeVisible();
  await expect(page.getByText('A cycle among the spans was cut. The scan was cut by its trace_spans cap.', { exact: true })).toBeVisible();

  await check();
});

// Playback steps from event to event, one per beat, on the page's own timers under a paused clock. The fixture's
// steps after 15:00 are 15:41, 15:46, 16:01, 17:01, 17:11, 17:14, 17:39 and 17:48; its now is 17:51.
test('playback steps from the scrubbed moment to the next event and back to live', async ({ page, baseURL }) => {
  const check = await watch(page, baseURL!);
  await page.clock.install({ time: new Date('2026-11-24T17:51:00Z') });
  await page.goto('/#t=' + token);
  await expect(page.getByText('Live', { exact: true })).toBeVisible();
  await page.clock.pauseAt(new Date('2026-11-24T18:00:00Z'));
  const header = page.locator('.euiHeader .euiHealth');
  const scrubber = page.getByRole('slider', { name: 'Time in the window' });
  const beat = () => page.clock.runFor(1000);
  // The range is in minutes from the window's start, 17:51 the day before.
  const scrubTo = (hhmm: string) => {
    const [h, m] = hhmm.split(':').map(Number);
    return scrubber.fill(String(((h + 24) * 60 + m - (17 * 60 + 51)) % 1440 || 1440));
  };

  await scrubTo('15:00');
  await expect(header).toHaveText('Paused at 15:00');
  await page.getByRole('button', { name: 'Play from 15:00' }).click();
  await expect(header).toHaveText('Playing at 15:41');
  await beat();
  await expect(header).toHaveText('Playing at 15:46');
  await beat();
  await expect(header).toHaveText('Playing at 16:01');

  await scrubTo('15:30');
  await expect(header).toHaveText('Paused at 15:30');
  await beat();
  await beat();
  await expect(header).toHaveText('Paused at 15:30');
  await page.getByRole('button', { name: 'Info' }).click();
  await expect(page.getByText(/ 15:30 UTC$/)).toBeVisible();
  await expect(page.getByText('Runs dropped', { exact: true })).toHaveCount(0);
  await page.getByRole('button', { name: 'Info' }).click();
  await page.clock.runFor(500);
  await expect(page.getByRole('dialog')).toHaveCount(0);

  await page.getByRole('button', { name: 'Play from 15:30' }).click();
  await expect(header).toHaveText('Playing at 15:41');
  await page.getByRole('button', { name: 'Pause' }).click();
  await expect(header).toHaveText('Paused at 15:41');
  await beat();
  await beat();
  await expect(header).toHaveText('Paused at 15:41');

  await page.getByRole('button', { name: 'Play from 15:41' }).click();
  for (const step of ['15:46', '16:01', '17:01', '17:11', '17:14', '17:39', '17:48']) {
    await expect(header).toHaveText('Playing at ' + step);
    await beat();
  }
  await expect(header).toHaveText('Live');
  await expect(scrubber).toBeFocused();
  await expect(page.getByRole('button', { name: 'Back to live' })).toHaveCount(0);
  await check();
});

// Under forced colours and more contrast EUI takes its high-contrast palette, so the trace's colours and the
// theme-driven custom properties come from that palette too; the surfaces render with no violation.
test.describe('high contrast', () => {
  test.use({ forcedColors: 'active', contrast: 'more' });

  test('the page renders under the high-contrast palette', async ({ page, baseURL }) => {
    const check = await watch(page, baseURL!);
    await page.goto('/#t=' + token);
    await expect(page.getByRole('button', { name: 'Receiver nomad-1' })).toBeVisible();
    await page.getByRole('button', { name: 'Pool nomad' }).click();
    await expect(page.getByRole('heading', { name: 'Pool nomad' })).toBeVisible();
    await page.getByRole('button', { name: /^Runs \(/ }).click();
    await page.getByRole('row', { name: new RegExp(failedRun.slice(0, 16)) }).click();
    await page.getByRole('tab', { name: 'Trace' }).click();
    await page.getByRole('button', { name: 'Load trace' }).click();
    await expect(page.getByRole('button', { name: /^task\.run, receiver/ })).toBeVisible();
    const bar = page.getByRole('button', { name: /^task\.submit, host/ }).locator('.w-bar');
    // The host bar's colour is the theme's vis token, not a hex value the page carries.
    expect(await bar.evaluate((el) => getComputedStyle(el).backgroundColor)).not.toBe('rgb(97, 162, 255)');
    await check();
  });
});
