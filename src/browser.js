import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { chromium } from 'patchright';

const CHALLENGE_TITLE = /just a moment|attention required|checking your browser|verify you are human/i;
const CHALLENGE_TIMEOUT_MS = 60000;
const LAST_ROUTE_TIMEOUT_MS = 120000;

// The browser exists to answer the Cloudflare challenge and nothing else. Once
// it holds a clearance, the pages are fetched over HTTP from the same proxy
// address, which is what the clearance is bound to.
export async function openClearedSession({ baseUrl, keyword, candidates, log }) {
    let lastError = new Error('no proxy candidate was provided');

    for (const [index, { label, url }] of candidates.entries()) {
        const started = Date.now();
        const timeoutMs = index === candidates.length - 1 ? LAST_ROUTE_TIMEOUT_MS : CHALLENGE_TIMEOUT_MS;
        let context;
        let userDataDir;
        try {
            userDataDir = await mkdtemp(join(tmpdir(), 'rozee-chrome-'));
            context = await chromium.launchPersistentContext(userDataDir, browserLaunchOptions(url));
            const page = context.pages()[0] ?? (await context.newPage());
            await clearChallenge(page, searchUrl(baseUrl, keyword), timeoutMs);
            log.info(
                `Cleared the challenge via ${label} in ${Math.round((Date.now() - started) / 1000)} s; fetching pages in the browser.`,
            );
            return await createSession({ context, page, userDataDir, proxyUrl: url, label, baseUrl, keyword, log });
        } catch (error) {
            lastError = error;
            log.warning(`Browser attempt via ${label} failed: ${shortMessage(error)}`);
            await context?.close().catch(() => {});
            if (userDataDir) await rm(userDataDir, { recursive: true, force: true }).catch(() => {});
        }
    }

    throw lastError;
}

// Real Chrome in a headed, persistent context with no viewport or user agent
// override: Patchright's stealth patches only cover this shape (Pattern C).
export function browserLaunchOptions(proxyUrl) {
    return {
        channel: 'chrome',
        headless: false,
        viewport: null,
        ...proxyOptions(proxyUrl),
        args: ['--no-sandbox', '--disable-dev-shm-usage'],
    };
}

async function createSession({ context, page, userDataDir, proxyUrl, label, baseUrl, keyword, log }) {
    return {
        label,
        proxyUrl,
        refresh: async () => {
            await clearChallenge(page, searchUrl(baseUrl, keyword));
            log.info(`Cleared the challenge again via ${label}.`);
        },
        fetchInPage: (offset) => fetchInPage(page, baseUrl, keyword, offset),
        close: async () => {
            await context.close().catch(() => {});
            await rm(userDataDir, { recursive: true, force: true }).catch(() => {});
        },
    };
}

function searchUrl(baseUrl, keyword) {
    return `${baseUrl}/job/jsearch/q/${encodeURIComponent(keyword)}`;
}

async function clearChallenge(page, url, timeoutMs = CHALLENGE_TIMEOUT_MS) {
    // A challenge page can keep the document "loading" for minutes, so a
    // navigation timeout here is expected; the page state tells us the outcome.
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: timeoutMs }).catch(() => {});

    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        const state = await readPageState(page);

        // An error page also stops saying "Just a moment", so it must not pass
        // as a cleared challenge; fail this route and try the next one.
        if (state.error) throw new Error(`Browser could not load rozee.pk through this route (${state.error})`);
        if (state.ready) {
            // The clearance redirect still runs after the title changes, and a
            // fetch during that redirect is aborted with the document.
            await settleAfterChallenge(page);
            return;
        }

        await page.waitForTimeout(2000);
    }

    throw new Error('Cloudflare challenge did not clear in the browser');
}

// Exported so the error-page and challenge cases stay covered by tests: an
// error page also stops saying "Just a moment", and once passed as a cleared
// challenge, which then failed every fetch with "Failed to fetch".
export async function readPageState(page) {
    const currentUrl = page.url();
    if (currentUrl.startsWith('chrome-error:') || currentUrl === 'about:blank') {
        return { error: currentUrl.slice(0, 40) };
    }

    let title = '';
    let textLength = 0;
    try {
        title = await page.title();
    } catch {
        title = '';
    }
    try {
        textLength = await page.evaluate(() => document.body?.innerText?.length ?? 0);
    } catch {
        textLength = 0;
    }

    const onSite = currentUrl.startsWith('https://www.rozee.pk/');
    const hasRealTitle = Boolean(title) && !CHALLENGE_TITLE.test(title);
    const ready = onSite && hasRealTitle && textLength > 200;

    return { ready };
}

async function settleAfterChallenge(page) {
    const deadline = Date.now() + 30000;
    while (Date.now() < deadline) {
        const url = page.url();
        if (!url.includes('__cf_chl_tk')) {
            await page.waitForLoadState('domcontentloaded').catch(() => {});
            await page.waitForTimeout(1500);
            return;
        }
        await page.waitForTimeout(1000);
    }
}

async function fetchInPage(page, baseUrl, keyword, offset) {
    const apiUrl = `${baseUrl}/services/job/jobSearch`;
    const payload = new URLSearchParams({
        jobType: 'Default',
        'filters[q]': keyword,
        'filters[fpn]': String(offset),
        uid: '',
    }).toString();

    for (let attempt = 1; attempt <= 4; attempt++) {
        try {
            return await page.evaluate(
                async ({ url, body }) => {
                    const response = await fetch(url, {
                        method: 'POST',
                        headers: {
                            'content-type': 'application/x-www-form-urlencoded; charset=UTF-8',
                            accept: 'application/json, text/javascript, */*; q=0.01',
                        },
                        body,
                        credentials: 'include',
                    });
                    return {
                        status: response.status,
                        text: await response.text(),
                        headers: {
                            'content-type': response.headers.get('content-type') ?? '',
                            'retry-after': response.headers.get('retry-after') ?? '',
                            'cf-ray': response.headers.get('cf-ray') ?? '',
                        },
                    };
                },
                { url: apiUrl, body: payload },
            );
        } catch (error) {
            const transient = /execution context was destroyed|navigat|failed to fetch/i.test(String(error?.message));
            if (!transient) throw error;
            if (attempt < 4) {
                await page.waitForTimeout(2000);
                continue;
            }

            // Last resort: the context's own request client shares the cookie
            // jar and the proxy, and does not die with the document.
            const response = await page.context().request.post(apiUrl, {
                form: { jobType: 'Default', 'filters[q]': keyword, 'filters[fpn]': String(offset), uid: '' },
                headers: {
                    accept: 'application/json, text/javascript, */*; q=0.01',
                    referer: searchUrl(baseUrl, keyword),
                    origin: baseUrl,
                },
            });
            return {
                status: response.status(),
                text: await response.text(),
                headers: {
                    'content-type': response.headers()['content-type'] ?? '',
                    'retry-after': response.headers()['retry-after'] ?? '',
                    'cf-ray': response.headers()['cf-ray'] ?? '',
                },
            };
        }
    }

    throw new Error('Browser request did not complete');
}

function proxyOptions(proxyUrl) {
    if (!proxyUrl) return {};
    const { hostname, port, username, password } = new URL(proxyUrl);
    return {
        proxy: {
            server: `http://${hostname}:${port}`,
            username: decodeURIComponent(username),
            password: decodeURIComponent(password),
        },
    };
}

function shortMessage(error) {
    return String(error?.message ?? error).slice(0, 160);
}
