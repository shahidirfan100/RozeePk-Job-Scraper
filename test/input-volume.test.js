import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

const raw = readFileSync(new URL('../src/main.js', import.meta.url), 'utf8');
const program = raw.replace(/^import .*;\r?\n/gm, '');
for (const [input, expectedCount, expectedQuery] of [
    [{}, 20, 'software engineer'],
    [{ keyword: '  Product  Manager ', results_wanted: 2 }, 2, 'Product Manager'],
    [{ keyword: 'Data Engineer', results_wanted: 100 }, 100, 'Data Engineer'],
]) {
    test(`Rozee saves ${expectedCount} unique jobs for "${expectedQuery}"`, async () => {
        const dataset = [];
        const offsets = [];
        const queries = [];
        const exits = [];
        await vm.runInNewContext(`(async () => { ${program} })()`, {
            Actor: {
                init: async () => {},
                getInput: async () => input,
                isAtHome: () => false,
                getEnv: () => ({}),
                pushData: async (rows) => dataset.push(...rows),
                exit: async ({ exitCode }) => exits.push(exitCode),
            },
            Impit: class {
                async fetch(_url, options) {
                    const body = new URLSearchParams(options.body);
                    const offset = Number(body.get('filters[fpn]'));
                    const query = body.get('filters[q]');
                    offsets.push(offset);
                    queries.push(query);
                    const basic = Array.from({ length: 20 }, (_, i) => {
                        const jid = String(1 + offset + i - (offset ? 1 : 0));
                        return { jid, title: query + ' ' + jid, city: 'Lahore' };
                    });
                    return new Response(JSON.stringify({ response: { numFound: 160, jobs: { basic, sponsored: [] } } }), {
                        headers: { 'content-type': 'application/json' },
                    });
                }
            },
            log: { info() {}, warning() {}, error() {}, exception() {} },
            setTimeout: (finish) => finish(),
            URLSearchParams,
        });
        assert.deepEqual(exits, [0]);
        assert.equal(dataset.length, expectedCount);
        assert.equal(new Set(dataset.map(({ job_id }) => job_id)).size, expectedCount);
        assert.ok(dataset.every(({ title }) => title.startsWith(expectedQuery + ' ')));
        assert.ok(queries.every((query) => query === expectedQuery));
        assert.deepEqual(offsets, Array.from({ length: offsets.length }, (_, i) => 20 * i));
        assert.equal(offsets.length, expectedCount === 100 ? 6 : 1);
    });
}
