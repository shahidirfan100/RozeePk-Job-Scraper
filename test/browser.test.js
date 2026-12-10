import assert from 'node:assert/strict';
import test from 'node:test';

import { readPageState } from '../src/browser.js';
import { createPageLoader } from '../src/page-loader.js';

function fakePage({ url, title = '', text = '' }) {
    return {
        url: () => url,
        title: async () => title,
        evaluate: async () => text.length,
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

test('an error page is reported as an error, not a cleared challenge', async () => {
    assert.deepEqual(await readPageState(fakePage({ url: 'chrome-error://chromewebdata/' })), {
        error: 'chrome-error://chromewebdata/',
    });
    assert.deepEqual(await readPageState(fakePage({ url: 'about:blank' })), { error: 'about:blank' });
});

test('the page loader stays on HTTP while it answers', async () => {
    const calls = [];
    const load = createPageLoader({
        httpFetch: async (offset) => {
            calls.push(offset);
            return { offset };
        },
        openBrowser: async () => {
            throw new Error('the browser must not open');
        },
    });

    assert.deepEqual(await load(0), { offset: 0 });
    assert.deepEqual(await load(20), { offset: 20 });
    assert.deepEqual(calls, [0, 20]);
});

test('the page loader hands the run to the browser after every HTTP route is refused', async () => {
    const httpCalls = [];
    const browserCalls = [];
    let closed = 0;
    const refusal = new Error('HTTP 403');

    const load = createPageLoader({
        httpFetch: async (offset) => {
            httpCalls.push(offset);
            throw refusal;
        },
        openBrowser: async (cause) => {
            assert.equal(cause, refusal);
            return {
                fetch: async (offset) => {
                    browserCalls.push(offset);
                    return { offset, via: 'browser' };
                },
                close: async () => {
                    closed += 1;
                },
            };
        },
    });

    assert.deepEqual(await load(0), { offset: 0, via: 'browser' });
    assert.deepEqual(await load(20), { offset: 20, via: 'browser' });
    assert.deepEqual(httpCalls, [0]);
    assert.deepEqual(browserCalls, [0, 20]);

    await load.close();
    assert.equal(closed, 1);
});

test('the page loader does not open the browser for a permanent rejection', async () => {
    const permanent = new Error('HTTP 404');
    permanent.permanent = true;
    let opened = 0;

    const load = createPageLoader({
        httpFetch: async () => {
            throw permanent;
        },
        openBrowser: async () => {
            opened += 1;
            return { fetch: async () => ({}), close: async () => {} };
        },
    });

    await assert.rejects(load(0), /HTTP 404/);
    assert.equal(opened, 0);
});
