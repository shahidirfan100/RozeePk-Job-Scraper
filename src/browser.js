import { chromium } from 'patchright';

const CHALLENGE_TITLE = /just a moment|attention required|checking your browser|verify you are human/i;
const CHALLENGE_TIMEOUT_MS = 120000;

// A plain HTTP client cannot answer Rozee's Cloudflare challenge, so this runs
// only after every HTTP route is refused. The first page pays the solve; later
// pages reuse the clearance cookie and answer in about two seconds.
export async function openBrowserSource({ baseUrl, keyword, candidates, log }) {
    let lastError = new Error('no proxy candidate was provided');

    for (const { label, url } of candidates) {
        const started = Date.now();
        let browser;
        try {
            browser = await chromium.launch({
                headless: false,
                channel: 'chrome',
                ...proxyOptions(url),
                args: ['--no-sandbox', '--disable-dev-shm-usage'],
            });
            const page = await browser.newPage({ locale: 'en-US', viewport: { width: 1366, height: 900 } });
            await clearChallenge(page, `${baseUrl}/job/jsearch/q/${encodeURIComponent(keyword)}`);
            log.info(`Browser cleared the challenge via ${label} in ${Math.round((Date.now() - started) / 1000)} s.`);
            return {
                fetch: (offset) => fetchWithRecovery(page, baseUrl, keyword, offset),
                close: () => browser.close(),
            };
        } catch (error) {
            lastError = error;
            log.warning(`Browser attempt via ${label} failed: ${shortMessage(error)}`);
            await browser?.close().catch(() => {});
        }
    }

    throw lastError;
}

async function clearChallenge(page, url) {
    // A challenge page can keep the document "loading" for minutes, so a
    // navigation timeout here is expected; the page state tells us the outcome.
    await page.goto(url, { waitUntil: 'domcontentloaded', timeout: CHALLENGE_TIMEOUT_MS }).catch(() => {});

    const deadline = Date.now() + CHALLENGE_TIMEOUT_MS;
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

// A clearance can expire mid-run; the page then shows the challenge again and
// the request comes back as 403. Re-solve once, then retry the same offset.
async function fetchWithRecovery(page, baseUrl, keyword, offset) {
    const first = await fetchInPage(page, baseUrl, keyword, offset);
    if (first.status !== 403) return first;

    try {
        await clearChallenge(page, `${baseUrl}/job/jsearch/q/${encodeURIComponent(keyword)}`);
    } catch {
        return first;
    }

    return fetchInPage(page, baseUrl, keyword, offset);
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
                    return { status: response.status, text: await response.text() };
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
                    referer: `${baseUrl}/job/jsearch/q/${encodeURIComponent(keyword)}`,
                    origin: baseUrl,
                },
            });
            return { status: response.status(), text: await response.text() };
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
