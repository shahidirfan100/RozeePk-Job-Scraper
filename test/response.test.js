import assert from 'node:assert/strict';
import test from 'node:test';

import {
    interpretResponse,
    mapJobRecord,
    matchesLocationFilter,
    mergeJobs,
    parseCoordinates,
    parseRetryAfter,
} from '../src/jobs.js';
import { buildRoutePlan, routeForAttempt } from '../src/routes.js';

function makeResponse(status, body, headers = {}) {
    return {
        status,
        headers: new Headers(headers),
        text: async () => body,
        body,
    };
}

function interpret(response) {
    return interpretResponse(response, response.body);
}

function validPayload() {
    return {
        response: {
            numFound: 1,
            jobs: { basic: [{ jid: '1', title: 'Test job' }], sponsored: [] },
        },
    };
}

test('omits missing coordinates and parses published coordinate pairs', () => {
    for (const value of [undefined, null, '', []]) {
        const coordinates = parseCoordinates(value);
        assert.equal(coordinates.latitude, undefined);
        assert.equal(coordinates.longitude, undefined);
    }

    assert.deepEqual(parseCoordinates(['33.71612084,73.06020856']), {
        latitude: 33.71612084,
        longitude: 73.06020856,
    });
});

test('accepts the documented response shape, including a valid empty page', () => {
    const populated = validPayload();
    const empty = { response: { numFound: 0, jobs: { basic: [], sponsored: [] } } };

    assert.equal(interpret(makeResponse(200, JSON.stringify(populated))).ok, true);
    const emptyOutcome = interpret(makeResponse(200, JSON.stringify(empty)));
    assert.equal(emptyOutcome.ok, true);
    assert.deepEqual(emptyOutcome.payload, empty);
});

test('keeps challenge, rate limit, and server errors retryable and honors Retry-After', () => {
    for (const status of [403, 429, 500, 503]) {
        const outcome = interpret(makeResponse(status, ''));
        assert.equal(outcome.ok, false);
        assert.notEqual(outcome.permanent, true);
    }

    assert.equal(interpret(makeResponse(429, '', { 'retry-after': '2' })).retryAfterMs, 2000);
    assert.equal(parseRetryAfter('30'), 30000);
    assert.equal(parseRetryAfter(null), null);
});

test('treats a challenge page served with 200 as retryable', () => {
    const outcome = interpret(makeResponse(200, '<title>Just a moment...</title>', { 'content-type': 'text/html' }));

    assert.equal(outcome.ok, false);
    assert.equal(outcome.reason, 'anti-bot challenge page');
    assert.notEqual(outcome.permanent, true);
});

test('marks permanent HTTP failures and broken bodies as non-retryable', () => {
    assert.equal(interpret(makeResponse(404, '')).permanent, true);

    const cases = [
        makeResponse(200, '<html></html>', { 'content-type': 'text/html' }),
        makeResponse(200, '{broken', { 'content-type': 'application/json' }),
        makeResponse(200, JSON.stringify({ response: {} }), { 'content-type': 'application/json' }),
    ];
    for (const response of cases) {
        const outcome = interpret(response);
        assert.equal(outcome.ok, false);
        assert.equal(outcome.permanent, true);
    }
});

test('merges basic and sponsored jobs without duplicating a job id', () => {
    const payload = {
        response: {
            jobs: {
                basic: [{ jid: '1' }, { jid: '2' }],
                sponsored: [{ jid: '2' }, { jid: '3' }],
            },
        },
    };

    assert.deepEqual(
        mergeJobs(payload).map((job) => job.jid),
        ['1', '2', '3'],
    );
    assert.deepEqual(mergeJobs(undefined), []);
});

test('maps a job record onto the documented dataset fields', () => {
    const record = mapJobRecord(
        {
            jid: '1960320',
            permaLink: 'software-engineer-islamabad-jobs-1960320',
            title: ' Software   Engineer ',
            company: 'Veevo Tech',
            companyLink: 'company/naseeb-enterprise-inc',
            city: 'Islamabad',
            country: 'Pakistan',
            latlng: ['33.71612084,73.06020856'],
            salaryNHide_exact: 60000,
            salaryTHide_exact: 90000,
            currency_unit: 'PKR',
            type: 'First Shift (Day)',
            experience_text: '2 Years',
            skills: ['Product Management', 'Software Development'],
            description_raw: '<p>Build things</p>',
            created: 'Nov 16, 2026',
            applyBy: '2026-11-21T00:00:00Z',
            sponsored: false,
            jobSource: 'external',
            description: 'duplicate',
        },
        'https://www.rozee.pk',
        '2026-11-25T07:14:35.676Z',
    );

    assert.equal(record.job_id, '1960320');
    assert.equal(record.title, 'Software Engineer');
    assert.equal(record.url, 'https://www.rozee.pk/software-engineer-islamabad-jobs-1960320');
    assert.equal(record.company_url, 'https://www.rozee.pk/company/naseeb-enterprise-inc');
    assert.equal(record.location, 'Islamabad');
    assert.equal(record.latitude, 33.71612084);
    assert.equal(record.longitude, 73.06020856);
    assert.equal(record.salary, 'PKR 60,000 - 90,000');
    assert.equal(record.salary_min, 60000);
    assert.equal(record.salary_max, 90000);
    assert.deepEqual(record.skills, ['Product Management', 'Software Development']);
    assert.equal(record.description_text, 'Build things');
    assert.equal(record.is_sponsored, false);
    assert.equal(record.scraped_at, '2026-11-25T07:14:35.676Z');
    assert.equal(record.description, undefined, 'the duplicate source description is dropped');
});

test('filters records by location text', () => {
    assert.equal(matchesLocationFilter({ location: 'Lahore, Punjab' }, 'lahore'), true);
    assert.equal(matchesLocationFilter({ location: 'Karachi' }, 'lahore'), false);
    assert.equal(matchesLocationFilter({ location: 'Karachi' }, ''), true);
});

test('defaults to residential Pakistan, then the other pools, then datacenter', () => {
    const plan = buildRoutePlan(undefined, true);

    assert.deepEqual(
        plan.map((tier) => tier.label),
        [
            'residential proxy (Pakistan)',
            'residential proxy (any country)',
            'residential proxy (United States)',
            'Apify Proxy (datacenter)',
        ],
    );
    assert.deepEqual(plan[0].config, {
        useApifyProxy: true,
        apifyProxyGroups: ['RESIDENTIAL'],
        apifyProxyCountry: 'PK',
    });
});

test('an explicit request for a default pool moves it to the front without duplicating it', () => {
    const sameAsDefault = buildRoutePlan(
        { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'PK' },
        true,
    );
    assert.deepEqual(
        sameAsDefault.map((tier) => tier.label),
        [
            'residential proxy (Pakistan)',
            'residential proxy (any country)',
            'residential proxy (United States)',
            'Apify Proxy (datacenter)',
        ],
    );

    const global = buildRoutePlan({ useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'] }, true);
    assert.deepEqual(
        global.map((tier) => tier.label),
        [
            'residential proxy (any country)',
            'residential proxy (Pakistan)',
            'residential proxy (United States)',
            'Apify Proxy (datacenter)',
        ],
    );
});

test('moves a pinned default pool to the front and keeps the rest as recovery', () => {
    const plan = buildRoutePlan(
        { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'PK' },
        true,
    );

    assert.deepEqual(
        plan.map((tier) => tier.label),
        [
            'residential proxy (Pakistan)',
            'residential proxy (any country)',
            'residential proxy (United States)',
            'Apify Proxy (datacenter)',
        ],
    );
    assert.equal(plan[0].config.apifyProxyCountry, 'PK');
});

test('honors an explicit proxy choice and a direct connection', () => {
    assert.deepEqual(buildRoutePlan({ useApifyProxy: false }, true), [{ label: 'direct connection', config: null }]);
    assert.deepEqual(buildRoutePlan(undefined, false)[0].label, 'direct connection');

    const custom = buildRoutePlan({ proxyUrls: ['http://user:pass@proxy.example.com:8080'] }, true);
    assert.equal(custom[0].label, 'custom proxy');
    assert.equal(custom.length, 5, 'Apify tiers stay available as recovery on the platform');

    const requested = buildRoutePlan({ useApifyProxy: true, apifyProxyCountry: 'US' }, true);
    assert.equal(requested[0].label, 'requested Apify Proxy route');
    assert.equal(requested[0].config.apifyProxyCountry, 'US');
});

test('walks the route plan in order and starts over when it runs out', () => {
    const plan = [{ label: 'a' }, { label: 'b' }];

    assert.deepEqual(
        [0, 1, 2, 3].map((attempt) => routeForAttempt(plan, attempt).label),
        ['a', 'b', 'a', 'b'],
    );
});
