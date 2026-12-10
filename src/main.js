import { Actor, log } from 'apify';
import { Impit } from 'impit';

import { openClearedSession } from './browser.js';
import {
    cleanText,
    interpretResponse,
    mapJobRecord,
    matchesLocationFilter,
    mergeJobs,
    permanentError,
    shortError,
} from './jobs.js';
import { createLoader } from './loader.js';
import { buildRoutePlan } from './routes.js';

// If a run fails, read API_DISCOVERY.md before changing the request.
await Actor.init();

const BASE_URL = 'https://www.rozee.pk';
const API_URL = `${BASE_URL}/services/job/jobSearch`;
const JOBS_PER_PAGE = 20;
const DEFAULT_KEYWORD = 'software engineer';
const DEFAULT_RESULTS_WANTED = 20;
const MAX_RESULTS = 1000;
const REQUEST_TIMEOUT_MS = 30000;
// Ten requests in two minutes tripped the challenge on 2026-12-10, so result
// pages stay far apart. The default 20-job run is a single request.
const PAGE_DELAY_MS = 20000;
// Rate limits and server errors get one retry before the run gives up; a
// challenge is handled by renewing the clearance instead.
const TRANSIENT_RETRY_MS = 10000;
const TRANSIENT_ATTEMPTS = 2;

let runError;
let loadPage;

try {
    const input = (await Actor.getInput()) ?? {};
    const keyword = cleanText(input.keyword) || DEFAULT_KEYWORD;
    const locationFilter = cleanText(input.location).toLowerCase();
    const resultsWanted = normalizeResultLimit(input.results_wanted);
    const scrapedAt = new Date().toISOString();

    const session = createSession(buildRoutePlan(input.proxyConfiguration, Actor.isAtHome()));

    log.info(`Searching Rozee.pk for "${keyword}", target ${resultsWanted} jobs.`);
    log.info(`Routes, in order: ${session.plan.map((route) => route.label).join(', ')}.`);

    loadPage = createLoader({
        openSession: async () => {
            log.info('Opening a browser session to clear the challenge, then fetching pages over HTTP.');
            const cleared = await openClearedSession({
                baseUrl: BASE_URL,
                keyword,
                candidates: await session.browserCandidates(),
                log,
            });
            return {
                ...cleared,
                client: new Impit({
                    browser: 'chrome',
                    timeout: REQUEST_TIMEOUT_MS,
                    ...(cleared.proxyUrl ? { proxyUrl: cleared.proxyUrl } : {}),
                }),
                fetchInPage: async (offset) => parseBrowserPayload(await cleared.fetchInPage(offset), offset),
            };
        },
        httpFetch: (cleared, offset) => fetchPageWithClearance(cleared, { keyword, offset }),
    });

    const seenJobIds = new Set();
    let totalSaved = 0;
    let totalAvailable = null;
    let offset = 0;

    while (totalSaved < resultsWanted) {
        if (Number.isFinite(totalAvailable) && offset >= totalAvailable) {
            log.info(`Reached the end of the result set at offset ${offset}.`);
            break;
        }

        let payload;
        try {
            payload = await loadPage(offset);
        } catch (error) {
            if (totalSaved > 0) {
                log.warning(
                    `Stopping at offset ${offset} after repeated request failures. Saved jobs are kept. Reason: ${shortError(error)}`,
                );
                break;
            }
            throw error;
        }

        const reportedTotal = Number(payload?.response?.numFound);
        if (Number.isFinite(reportedTotal)) totalAvailable = reportedTotal;

        if (offset === 0) {
            log.info(
                `The API reports ${Number.isFinite(totalAvailable) ? totalAvailable : 'an unknown number of'} matching jobs.`,
            );
        }

        const jobs = mergeJobs(payload);
        if (jobs.length === 0) {
            log.info(`No jobs returned at offset ${offset}.`);
            break;
        }

        const savedOnPage = await pushJobs(jobs, {
            seenJobIds,
            locationFilter,
            resultsWanted,
            totalSaved,
            scrapedAt,
        });

        totalSaved += savedOnPage;
        log.info(
            `Offset ${offset}: received ${jobs.length}, saved ${savedOnPage}, total ${totalSaved}/${resultsWanted}.`,
        );

        offset += JOBS_PER_PAGE;
        if (offset >= MAX_RESULTS) break;
        if (totalSaved < resultsWanted) await sleep(PAGE_DELAY_MS);
    }

    if (totalSaved === 0) {
        log.warning('No jobs matched the search. Try a broader keyword or leave the location filter empty.');
    } else if (totalSaved < resultsWanted) {
        const totalText = Number.isFinite(totalAvailable)
            ? `Rozee reported ${totalAvailable} matches for this search`
            : 'Rozee returned no more matches';
        const filterText = locationFilter ? '; the location filter removed the rest' : '';
        log.info(`Finished with ${totalSaved} jobs. ${totalText}${filterText}.`);
    } else {
        log.info(`Finished with the requested ${totalSaved} jobs.`);
    }
} catch (error) {
    runError = error instanceof Error ? error : new Error(String(error));
    log.error(`RozeePk scraper failed: ${shortError(runError)}`);
    log.exception(runError, 'Run ended with an error.');
} finally {
    await loadPage?.close().catch(() => {});
    await Actor.exit({ exitCode: runError ? 1 : 0 });
}

function normalizeResultLimit(value) {
    const numeric = Number(value);
    if (!Number.isFinite(numeric)) return DEFAULT_RESULTS_WANTED;
    return Math.min(MAX_RESULTS, Math.max(1, Math.floor(numeric)));
}

function createSession(plan) {
    return {
        plan,
        proxyConfigurations: new Map(),
        attempts: 0,
        runKey: String(Actor.getEnv()?.actorRunId ?? Date.now())
            .replace(/[^a-zA-Z0-9]/g, '')
            .slice(0, 10),

        // One fresh address per route, in plan order.
        async browserCandidates() {
            const candidates = [];
            for (const route of this.plan) {
                candidates.push({
                    label: route.label,
                    url: route.config ? await this.newProxyUrl(route) : null,
                });
            }
            return candidates;
        },

        // A new session id means a new egress address. The clearance is bound
        // to the address, so the HTTP client must reuse this exact URL.
        async newProxyUrl(route) {
            let proxyConfiguration = this.proxyConfigurations.get(route.label);
            if (!proxyConfiguration) {
                proxyConfiguration = await Actor.createProxyConfiguration(route.config);
                this.proxyConfigurations.set(route.label, proxyConfiguration);
            }
            const sessionId = `rozee_${this.runKey}_${(this.attempts += 1)}`.slice(0, 48);
            return proxyConfiguration.newUrl(sessionId);
        },
    };
}

// Fetches one page over HTTP from the address that just cleared the challenge.
async function fetchPageWithClearance(cleared, { keyword, offset }) {
    const body = new URLSearchParams({
        jobType: 'Default',
        'filters[q]': keyword,
        'filters[fpn]': String(offset),
        uid: '',
    }).toString();

    const cookie = await cleared.cookies();
    const userAgent = await cleared.userAgent();
    let lastError = new Error(`No request was attempted for offset ${offset}`);

    for (let attempt = 0; attempt < TRANSIENT_ATTEMPTS; attempt++) {
        const response = await cleared.client.fetch(API_URL, {
            method: 'POST',
            headers: {
                'content-type': 'application/x-www-form-urlencoded; charset=UTF-8',
                accept: 'application/json, text/javascript, */*; q=0.01',
                referer: `${BASE_URL}/job/jsearch/q/${encodeURIComponent(keyword)}`,
                origin: BASE_URL,
                ...(cookie ? { cookie } : {}),
                ...(userAgent ? { 'user-agent': userAgent } : {}),
            },
            body,
            redirect: 'follow',
            timeout: REQUEST_TIMEOUT_MS,
        });

        const outcome = interpretResponse(response, await response.text());
        if (outcome.ok) return outcome.payload;
        if (outcome.permanent) {
            throw permanentError(`Request at offset ${offset} was rejected: ${outcome.reason}`);
        }

        lastError = new Error(`Request for offset ${offset} was refused: ${outcome.reason}`);
        if (outcome.challenge) {
            lastError.needsClearance = true;
            throw lastError;
        }

        const waitMs = Math.min(outcome.retryAfterMs ?? 2000, TRANSIENT_RETRY_MS);
        await sleep(waitMs);
    }

    throw lastError;
}

// The in-page fetch returns raw text, so the same rule applies: only a JSON body
// with a jobs array counts as data.
function parseBrowserPayload(result, offset) {
    if (result?.status === 200) {
        try {
            const payload = JSON.parse(result.text);
            const jobs = payload?.response?.jobs;
            if (Array.isArray(jobs?.basic) || Array.isArray(jobs?.sponsored)) return payload;
        } catch {
            // handled below
        }
    }

    const error = new Error(
        `Browser request for offset ${offset} returned HTTP ${result?.status ?? 'none'} without job JSON`,
    );
    error.challenge = true;
    throw error;
}

async function pushJobs(items, { seenJobIds, locationFilter, resultsWanted, totalSaved, scrapedAt }) {
    const remaining = resultsWanted - totalSaved;
    if (remaining <= 0) return 0;

    const mappedJobs = [];
    for (const item of items) {
        let record;
        try {
            record = mapJobRecord(item, BASE_URL, scrapedAt);
        } catch (error) {
            log.warning(`Skipped a malformed job record: ${shortError(error)}`);
            continue;
        }

        const dedupeKey = record.job_id || record.url;
        if (!dedupeKey || seenJobIds.has(dedupeKey)) continue;
        if (!matchesLocationFilter(record, locationFilter)) continue;

        seenJobIds.add(dedupeKey);
        mappedJobs.push(record);

        if (mappedJobs.length >= remaining) break;
    }

    if (mappedJobs.length > 0) {
        await Actor.pushData(mappedJobs);
    }

    return mappedJobs.length;
}

async function sleep(ms) {
    return new Promise((resolve) => {
        setTimeout(resolve, ms);
    });
}
