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

function createFetchHarness(fetchImplementation, { plan = [{ label: 'test route' }], rotateRoute } = {}) {
    const rotations = [];
    // The stub mirrors the real route switch: it clears the client.
    /* eslint-disable no-param-reassign -- stands in for rotateRoute */
    const defaultRotate = async (state) => {
        rotations.push(state.tierIndex);
        state.client = null;
    };
    /* eslint-enable no-param-reassign */
    const stubRotate = rotateRoute ?? defaultRotate;
    const context = createContext({
        API_URL: 'https://example.test/search',
        BASE_URL: 'https://example.test',
        CHALLENGE_CYCLES: 3,
        REQUEST_TIMEOUT_MS: 30000,
        log: { info() {}, warning() {} },
        getClient: async () => ({ fetch: fetchImplementation }),
        rotateRoute: stubRotate,
        backoff: async () => {},
    });
    loadFunction(context, 'fetchPage', 'getClient');
    return {
        fetchPage: context.fetchPage,
        rotations,
        session: { plan, tierIndex: 0, attempt: 0, client: null },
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

    for (const status of [403, 429, 500, 503]) {
        const outcome = interpret(context, makeResponse(status, ''));
        assert.equal(outcome.ok, false);
        assert.notEqual(outcome.permanent, true);
    }

    const limited = interpret(context, makeResponse(429, '', { 'retry-after': '2' }));
    assert.equal(limited.retryAfterMs, 2000);
});

test('keeps a recognized challenge page retryable', () => {
    const context = createContext();
    const outcome = interpret(
        context,
        makeResponse(200, '<title>Just a moment...</title>', { 'content-type': 'text/html' }),
    );

    assert.equal(outcome.ok, false);
    assert.equal(outcome.reason, 'anti-bot challenge page');
    assert.notEqual(outcome.permanent, true);
});

test('marks permanent HTTP failures as non-retryable', () => {
    const context = createContext();
    assert.equal(interpret(context, makeResponse(404, '')).permanent, true);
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
        makeResponse(429, '', { 'retry-after': '1' }),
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

test('fails with the last 403 once the challenge budget is spent', async () => {
    let calls = 0;
    const { fetchPage, session } = createFetchHarness(async () => {
        calls += 1;
        return makeResponse(403, '', { 'cf-ray': 'test-SIN' });
    });

    await assert.rejects(
        fetchPage(session, { keyword: 'software engineer', offset: 0 }),
        /No usable response for offset 0 after 3 attempts\. Last failure: HTTP 403 \(cf-ray test-SIN\)/,
    );
    // One route in the plan, three cycles.
    assert.equal(calls, 3);
});

test('spends one pass per route before it gives up', async () => {
    const plan = [{ label: 'first' }, { label: 'second' }, { label: 'third' }];
    let calls = 0;
    const { fetchPage, rotations, session } = createFetchHarness(
        async () => {
            calls += 1;
            return makeResponse(403, '');
        },
        { plan },
    );

    await assert.rejects(fetchPage(session, { keyword: 'software engineer', offset: 0 }), /after 9 attempts/);
    assert.equal(calls, 9);
    assert.equal(rotations.length, 8);
});

test('a challenge rotates the route before the next attempt', async () => {
    const plan = [{ label: 'first' }, { label: 'second' }];
    let calls = 0;
    const { fetchPage, rotations, session } = createFetchHarness(
        async () => {
            calls += 1;
            return calls === 1
                ? makeResponse(403, '')
                : makeResponse(200, JSON.stringify(validPayload()), { 'content-type': 'application/json' });
        },
        { plan },
    );

    const payload = await fetchPage(session, { keyword: 'software engineer', offset: 0 });

    assert.equal(calls, 2);
    assert.deepEqual(rotations, [0]);
    assert.equal(payload.response.numFound, 1);
});
