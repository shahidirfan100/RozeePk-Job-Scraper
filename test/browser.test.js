import assert from 'node:assert/strict';
import test from 'node:test';

import { browserLaunchOptions, readPageState } from '../src/browser.js';
import { createLoader } from '../src/loader.js';

function fakePage({ url, title = '', text = '' }) {
    return {
        url: () => url,
        title: async () => title,
        evaluate: async () => text.length,
    };
}

function clearanceError(message = 'HTTP 403') {
    const error = new Error(message);
    error.needsClearance = true;
    return error;
}

function fakeSession(overrides = {}) {
    const calls = { refresh: 0, inPage: [], closed: 0 };
    return {
        calls,
        session: {
            refresh: async () => {
                calls.refresh += 1;
            },
            fetchInPage: async (offset) => {
                calls.inPage.push(offset);
                return { offset, via: 'page' };
            },
            close: async () => {
                calls.closed += 1;
            },
            ...overrides,
        },
    };
}

test('a cleared challenge needs the Rozee origin, a real title, and body text', async () => {
    const ready = await readPageState(
        fakePage({ url: 'https://www.rozee.pk/job/jsearch/q/x', title: 'Jobs in Pakistan', text: 'x'.repeat(500) }),
    );
    assert.equal(ready.ready, true);

    const challenge = await readPageState(
        fakePage({ url: 'https://www.rozee.pk/', title: 'Just a moment...', text: 'x'.repeat(500) }),
    );
    assert.equal(challenge.ready, false);

    const elsewhere = await readPageState(
        fakePage({ url: 'https://example.com/', title: 'Jobs', text: 'x'.repeat(500) }),
    );
    assert.equal(elsewhere.ready, false);

    const thin = await readPageState(fakePage({ url: 'https://www.rozee.pk/', title: 'Jobs', text: 'short' }));
    assert.equal(thin.ready, false);
});

test('launches real Chrome headed with no viewport override and the route proxy', () => {
    const options = browserLaunchOptions('http://user:pass@proxy.example.com:8080');
    assert.equal(options.channel, 'chrome');
    assert.equal(options.headless, false);
    assert.equal(options.viewport, null);
    assert.deepEqual(options.proxy, { server: 'http://proxy.example.com:8080', username: 'user', password: 'pass' });
    assert.equal(browserLaunchOptions(null).proxy, undefined);
});

test('an error page is reported as an error, not a cleared challenge', async () => {
    assert.deepEqual(await readPageState(fakePage({ url: 'chrome-error://chromewebdata/' })), {
        error: 'chrome-error://chromewebdata/',
    });
    assert.deepEqual(await readPageState(fakePage({ url: 'about:blank' })), { error: 'about:blank' });
});

test('opens one session and fetches every page over HTTP while the clearance holds', async () => {
    const { session, calls } = fakeSession();
    let opened = 0;
    const load = createLoader({
        openSession: async () => {
            opened += 1;
            return session;
        },
        httpFetch: async (_session, offset) => ({ offset }),
    });

    assert.deepEqual(await load(0), { offset: 0 });
    assert.deepEqual(await load(20), { offset: 20 });
    assert.equal(opened, 1);
    assert.equal(calls.refresh, 0);
    assert.deepEqual(calls.inPage, []);
});

test('renews the clearance once and retries the same page over HTTP', async () => {
    const { session, calls } = fakeSession();
    let callsToHttp = 0;
    const load = createLoader({
        openSession: async () => session,
        httpFetch: async (_session, offset) => {
            callsToHttp += 1;
            if (callsToHttp === 1) throw clearanceError();
            return { offset };
        },
    });

    assert.deepEqual(await load(0), { offset: 0 });
    assert.equal(calls.refresh, 1);
    assert.equal(callsToHttp, 2);
    assert.deepEqual(calls.inPage, []);
});

test('falls back to the in-page fetch when the clearance does not hold', async () => {
    const { session, calls } = fakeSession();
    const load = createLoader({
        openSession: async () => session,
        httpFetch: async () => {
            throw clearanceError();
        },
    });

    assert.deepEqual(await load(0), { offset: 0, via: 'page' });
    assert.equal(calls.refresh, 1);
    assert.deepEqual(calls.inPage, [0]);
});

test('opens a fresh session when the clearance cannot be renewed on the old address', async () => {
    const first = fakeSession({
        refresh: async () => {
            throw new Error('Cloudflare challenge did not clear in the browser');
        },
    });
    const second = fakeSession();
    let opened = 0;

    const load = createLoader({
        openSession: async () => {
            opened += 1;
            return opened === 1 ? first.session : second.session;
        },
        httpFetch: async (session, offset) => {
            if (session === first.session) throw clearanceError();
            return { offset, via: 'new-session' };
        },
    });

    assert.deepEqual(await load(0), { offset: 0, via: 'new-session' });
    assert.equal(opened, 2);
    assert.equal(first.calls.closed, 1);
    assert.deepEqual(first.calls.inPage, []);
});

test('does not renew the clearance for a plain failure', async () => {
    const { session, calls } = fakeSession();
    const limited = new Error('HTTP 429 rate limit');
    const load = createLoader({
        openSession: async () => session,
        httpFetch: async () => {
            throw limited;
        },
    });

    await assert.rejects(load(0), /HTTP 429/);
    assert.equal(calls.refresh, 0);
    assert.deepEqual(calls.inPage, []);
});

test('closes the session it opened', async () => {
    const { session, calls } = fakeSession();
    const load = createLoader({
        openSession: async () => session,
        httpFetch: async (_session, offset) => ({ offset }),
    });

    await load(0);
    await load.close();
    assert.equal(calls.closed, 1);
});
