import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

const source = readFileSync(new URL('../src/main.js', import.meta.url), 'utf8').replace(/\r\n/g, '\n');
const blockMarkersSource = source.match(/const BLOCK_MARKERS = (\[[^\n]+\]);/)?.[1];
assert.ok(blockMarkersSource);

// Load the pure response helpers without starting the Actor.
function createContext(overrides = {}) {
    const context = vm.createContext({ Date, JSON, URLSearchParams, ...overrides });
    vm.runInContext(`const BLOCK_MARKERS = ${blockMarkersSource};`, context);
    loadFunction(context, 'parseRetryAfter', 'mergeJobs');
    loadFunction(context, 'interpretResponse', 'permanentError');
    loadFunction(context, 'permanentError', 'shortError');
    loadFunction(context, 'shortError', 'parseRetryAfter');
    loadFunction(context, 'parseCoordinates', 'sanitizeValue');
    return context;
}

function loadFunction(context, name, nextName) {
    const start = source.indexOf(`function ${name}(`);
    const functionEnd = source.indexOf(`\nfunction ${nextName}(`, start);
    const asyncEnd = source.indexOf(`\nasync function ${nextName}(`, start);
    const end = functionEnd >= 0 ? functionEnd : asyncEnd;
    const sliceStart = source.slice(start - 6, start) === 'async ' ? start - 6 : start;
    assert.ok(start >= 0 && end > sliceStart, `Could not load ${name}`);
    vm.runInContext(source.slice(sliceStart, end), context);
}

function makeResponse(status, body, headers = {}) {
    return {
        status,
        headers: new Headers(headers),
        text: async () => body,
        body,
    };
}

function interpret(context, response) {
    return context.interpretResponse(response, response.body);
}

function validPayload() {
    return {
        response: {
            numFound: 1,
            jobs: { basic: [{ jid: '1', title: 'Test job' }], sponsored: [] },
        },
    };
}

function createFetchHarness(fetchImplementation) {
    const context = createContext({
        API_URL: 'https://example.test/search',
        BASE_URL: 'https://example.test',
        MAX_PAGE_ATTEMPTS: 5,
        REQUEST_TIMEOUT_MS: 30000,
        log: { info() {}, warning() {} },
        getClient: async () => ({ fetch: fetchImplementation }),
        recover: async () => {},
    });
    loadFunction(context, 'fetchPage', 'getClient');
    return {
        fetchPage: context.fetchPage,
        session: { plan: [{ label: 'test route' }], tierIndex: 0, profileIndex: 0, attempt: 0, client: null },
    };
}

test('omits missing coordinates and parses published coordinate pairs', () => {
    const { parseCoordinates } = createContext();

    for (const value of [undefined, null, '', []]) {
        const coordinates = parseCoordinates(value);
        assert.equal(coordinates.latitude, undefined);
        assert.equal(coordinates.longitude, undefined);
    }

    assert.deepEqual(JSON.parse(JSON.stringify(parseCoordinates(['33.71612084,73.06020856']))), {
        latitude: 33.71612084,
        longitude: 73.06020856,
    });
});

test('accepts the documented response shape, including a valid empty page', () => {
    const context = createContext();
    const populated = validPayload();
    const empty = { response: { numFound: 0, jobs: { basic: [], sponsored: [] } } };

    const populatedOutcome = interpret(
        context,
        makeResponse(200, JSON.stringify(populated), { 'content-type': 'application/json' }),
    );
    const emptyOutcome = interpret(
        context,
        makeResponse(200, JSON.stringify(empty), { 'content-type': 'application/json' }),
    );

    assert.equal(populatedOutcome.ok, true);
    assert.equal(emptyOutcome.ok, true);
    assert.deepEqual(JSON.parse(JSON.stringify(populatedOutcome.payload)), populated);
    assert.deepEqual(JSON.parse(JSON.stringify(emptyOutcome.payload)), empty);
});

test('keeps documented temporary statuses retryable and honors Retry-After', () => {
    const context = createContext();

    for (const status of [500, 503]) {
        const outcome = interpret(context, makeResponse(status, ''));
        assert.equal(outcome.ok, false);
        assert.notEqual(outcome.permanent, true);
    }

    const limited = interpret(context, makeResponse(503, '', { 'retry-after': '2' }));
    assert.equal(limited.retryAfterMs, 2000);
});

test('stops at a recognized challenge page', () => {
    const context = createContext();
    const outcome = interpret(
        context,
        makeResponse(200, '<title>Just a moment...</title>', { 'content-type': 'text/html' }),
    );

    assert.equal(outcome.ok, false);
    assert.equal(outcome.reason, 'anti-bot challenge page');
    assert.equal(outcome.permanent, true);
});

test('marks permanent HTTP failures as non-retryable', () => {
    const context = createContext();
    for (const status of [401, 403, 404, 429]) assert.equal(interpret(context, makeResponse(status, '')).permanent, true);
});

test('marks HTML, invalid JSON, and unexpected JSON shapes as permanent failures', () => {
    const context = createContext();
    const cases = [
        makeResponse(200, '<html></html>', { 'content-type': 'text/html' }),
        makeResponse(200, '{broken', { 'content-type': 'application/json' }),
        makeResponse(200, JSON.stringify({ response: {} }), { 'content-type': 'application/json' }),
    ];

    for (const response of cases) {
        const outcome = interpret(context, response);
        assert.equal(outcome.ok, false);
        assert.equal(outcome.permanent, true);
    }
});

test('recovers from temporary failures within the attempt budget', async () => {
    const responses = [
        makeResponse(500, '', { 'retry-after': '1' }),
        makeResponse(503, ''),
        makeResponse(200, JSON.stringify(validPayload()), { 'content-type': 'application/json' }),
    ];
    let calls = 0;
    const { fetchPage, session } = createFetchHarness(async () => responses[calls++]);

    const payload = await fetchPage(session, { keyword: 'software engineer', offset: 0 });

    assert.equal(calls, 3);
    assert.equal(payload.response.numFound, 1);
});

test('stops after one request when the payload is malformed', async () => {
    let calls = 0;
    const { fetchPage, session } = createFetchHarness(async () => {
        calls += 1;
        return makeResponse(200, '{broken', { 'content-type': 'application/json' });
    });

    await assert.rejects(fetchPage(session, { keyword: 'software engineer', offset: 0 }), /invalid JSON/);
    assert.equal(calls, 1);
});

test('recovers from a transport timeout within the attempt budget', async () => {
    let calls = 0;
    const { fetchPage, session } = createFetchHarness(async () => {
        calls += 1;
        if (calls < 3) throw new Error('Request timed out after 30000 ms');
        return makeResponse(200, JSON.stringify(validPayload()), { 'content-type': 'application/json' });
    });

    const payload = await fetchPage(session, { keyword: 'software engineer', offset: 0 });

    assert.equal(calls, 3);
    assert.equal(payload.response.numFound, 1);
});

test('does not re-request a refused or rate-limited page', async () => {
    for (const status of [401, 403, 429]) {
        let calls = 0;
        const { fetchPage, session } = createFetchHarness(async () => {
            calls += 1;
            return makeResponse(status, '');
        });
        await assert.rejects(fetchPage(session, { keyword: 'software engineer', offset: 0 }), new RegExp(`HTTP ${status}`));
        assert.equal(calls, 1);
    }
});

test('does not re-request a recognized challenge', async () => {
    let calls = 0;
    const { fetchPage, session } = createFetchHarness(async () => {
        calls += 1;
        return makeResponse(200, '<title>Just a moment...</title>', { 'content-type': 'text/html' });
    });
    await assert.rejects(fetchPage(session, { keyword: 'software engineer', offset: 0 }), /anti-bot challenge page/);
    assert.equal(calls, 1);
});
