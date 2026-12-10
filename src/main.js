import { Actor, log } from 'apify';
import { Impit } from 'impit';

import { openBrowserSource } from './browser.js';
import {
    cleanText,
    interpretResponse,
    mapJobRecord,
    matchesLocationFilter,
    mergeJobs,
    permanentError,
    shortError,
} from './jobs.js';
import { createPageLoader } from './page-loader.js';
import { buildRoutePlan, routeForAttempt } from './routes.js';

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
// Each HTTP attempt takes a fresh address; the address is the variable that
// decides whether Rozee serves the page. Four attempts cover every route once
// in about fifteen seconds, then the browser takes over.
const MAX_HTTP_ATTEMPTS = 4;
const BACKOFF_CAP_MS = 15000;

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
    const recoveryRoutes = session.plan
        .slice(1)
        .map((tier) => tier.label)
        .join(', ');
    log.info(`Request route: ${session.plan[0].label}. Recovery routes: ${recoveryRoutes || 'none'}.`);

    loadPage = createPageLoader({
        httpFetch: (offset) => session.fetchHttpPage({ keyword, offset }),
        openBrowser: async (cause) => {
            log.info(`Every HTTP route was refused (${shortError(cause)}); opening a browser session.`);
            const source = await openBrowserSource({
                baseUrl: BASE_URL,
                keyword,
                candidates: await session.browserCandidates(),
                log,
            });
            return {
                fetch: async (offset) => parseBrowserPayload(await source.fetch(offset), offset),
                close: source.close,
            };
        },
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
        client: null,
        clientRoute: null,
        proxyConfigurations: new Map(),
        attempts: 0,
        runKey: String(Actor.getEnv()?.actorRunId ?? Date.now())
            .replace(/[^a-zA-Z0-9]/g, '')
            .slice(0, 10),

        // One page over HTTP, tried on a fresh address each time. The client
        // that last answered is reused for the next page, so a healthy route
        // costs no extra proxy setup.
        async fetchHttpPage({ keyword, offset }) {
            const body = new URLSearchParams({
                jobType: 'Default',
                'filters[q]': keyword,
                'filters[fpn]': String(offset),
                uid: '',
            }).toString();

            let lastError = new Error(`No request was attempted for offset ${offset}`);
            const attemptLimit = Math.min(this.plan.length, MAX_HTTP_ATTEMPTS);

            for (let attempt = 0; attempt < attemptLimit; attempt++) {
                let client;
                let route;
                if (attempt === 0 && this.client) {
                    client = this.client;
                    route = this.clientRoute;
                } else {
                    route = routeForAttempt(this.plan, attempt);
                    client = await this.createClient(route);
                    log.info(`Offset ${offset}: attempt ${attempt + 1}/${attemptLimit} via ${route.label}.`);
                }

                let outcome;
                try {
                    const response = await client.fetch(API_URL, {
                        method: 'POST',
                        headers: {
                            'content-type': 'application/x-www-form-urlencoded; charset=UTF-8',
                            accept: 'application/json, text/javascript, */*; q=0.01',
                            referer: `${BASE_URL}/job/jsearch/q/${encodeURIComponent(keyword)}`,
                            origin: BASE_URL,
                        },
                        body,
                        redirect: 'follow',
                        timeout: REQUEST_TIMEOUT_MS,
                    });
                    outcome = interpretResponse(response, await response.text());
                } catch (error) {
                    lastError = error;
                    this.client = null;
                    log.warning(`Offset ${offset}: ${shortError(error)}. Trying another address.`);
                    await sleep(attemptBackoffMs(attempt));
                    continue;
                }

                if (outcome.ok) {
                    this.client = client;
                    this.clientRoute = route;
                    return outcome.payload;
                }

                if (outcome.permanent) {
                    throw permanentError(`Request at offset ${offset} was rejected: ${outcome.reason}`);
                }

                lastError = new Error(`Request for offset ${offset} was refused: ${outcome.reason}`);
                this.client = null;
                log.warning(`Offset ${offset}: ${outcome.reason}. Trying another address.`);
                await sleep(
                    outcome.retryAfterMs ? Math.min(outcome.retryAfterMs, BACKOFF_CAP_MS) : attemptBackoffMs(attempt),
                );
            }

            throw lastError;
        },

        async createClient(route) {
            const proxyUrl = route.config ? await this.newProxyUrl(route) : null;
            return new Impit({
                browser: 'chrome',
                timeout: REQUEST_TIMEOUT_MS,
                ...(proxyUrl ? { proxyUrl } : {}),
            });
        },

        // A new session id means a new egress address, which clears a challenge.
        async newProxyUrl(route) {
            let proxyConfiguration = this.proxyConfigurations.get(route.label);
            if (!proxyConfiguration) {
                proxyConfiguration = await Actor.createProxyConfiguration(route.config);
                this.proxyConfigurations.set(route.label, proxyConfiguration);
            }
            const sessionId = `rozee_${this.runKey}_${(this.attempts += 1)}`.slice(0, 48);
            return proxyConfiguration.newUrl(sessionId);
        },

        // One fresh address per route for the browser solve, in plan order.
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
    };
}

// The browser returns raw text, so the same rule applies: only a JSON body with
// a jobs array counts as data.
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

function attemptBackoffMs(attempt) {
    return Math.min(500 * 2 ** attempt, 8000) + Math.floor(Math.random() * 500);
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
