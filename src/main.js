import { Actor, log } from 'apify';
import { Impit } from 'impit';

// If a run fails, read API_DISCOVERY.md before changing the request.
await Actor.init();

const BASE_URL = 'https://www.rozee.pk';
const API_URL = `${BASE_URL}/services/job/jobSearch`;
const JOBS_PER_PAGE = 20;
const DEFAULT_KEYWORD = 'software engineer';
const DEFAULT_RESULTS_WANTED = 20;
const MAX_RESULTS = 1000;
const REQUEST_TIMEOUT_MS = 30000;
// A Cloudflare challenge follows the egress address, not the client, so
// recovery changes route instead of sitting on the blocked address.
const ROUTE_PAUSE_MS = 2000;
// Pool-wide blocks lift on their own schedule: every route was refused at
// 08:04 on 2026-12-10 and the same input worked on the first try at 08:09.
// So one full pass over the routes is not the last word; wait and pass again.
const CHALLENGE_CYCLES = 3;
const CHALLENGE_COOLDOWN_MS = 60000;
// A burst trips the challenge: about ten requests in two minutes did on
// 2026-12-10. Multi-page pacing is not measured, so this stays conservative.
const PAGE_DELAY_MS = 20000;
const TRANSPORT_BACKOFF_BASE_MS = 1000;
const TRANSPORT_BACKOFF_MAX_MS = 15000;

const BLOCK_MARKERS = ['just a moment', 'challenge-platform', 'cf_chl', 'attention required', 'access denied'];

const DUPLICATE_SOURCE_FIELDS = new Set(['description', 'description_raw']);

let runError;

try {
    const input = (await Actor.getInput()) ?? {};
    const keyword = cleanText(input.keyword) || DEFAULT_KEYWORD;
    const locationFilter = cleanText(input.location).toLowerCase();
    const resultsWanted = normalizeResultLimit(input.results_wanted);
    const scrapedAt = new Date().toISOString();

    const session = createSession(buildProxyPlan(input.proxyConfiguration));

    log.info(`Searching Rozee.pk for "${keyword}", target ${resultsWanted} jobs.`);
    const primaryRoute = session.plan[0]?.label ?? 'direct connection';
    const recoveryTierLabels = session.plan.slice(1).map((tier) => tier.label);
    const recoveryRoutes = recoveryTierLabels.join(', ') || 'none';
    log.info(`Request route: ${primaryRoute}. Recovery routes: ${recoveryRoutes}.`);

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
            payload = await fetchPage(session, { keyword, offset });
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
            if (Number.isFinite(totalAvailable) && totalAvailable < resultsWanted) {
                log.info(`That is fewer than the requested ${resultsWanted}; the run will save every match.`);
            }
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
    await Actor.exit({ exitCode: runError ? 1 : 0 });
}

function cleanText(value) {
    if (value === null || value === undefined) return '';
    return String(value)
        .replace(/\s+/g, ' ')
        .replace(/\u00A0/g, ' ')
        .trim();
}

function normalizeResultLimit(value) {
    const numeric = Number(value);
    if (!Number.isFinite(numeric)) return DEFAULT_RESULTS_WANTED;
    return Math.min(MAX_RESULTS, Math.max(1, Math.floor(numeric)));
}

function buildProxyPlan(proxyInput) {
    const plan = [];
    const seen = new Set();

    const addTier = (label, config) => {
        const key = config ? JSON.stringify(config) : 'direct';
        if (seen.has(key)) return;
        seen.add(key);
        plan.push({ label, config });
    };

    // Residential first: datacenter egress gets a Cloudflare 403 on this target.
    const addApifyTiers = () => {
        addTier('residential proxy (Pakistan)', {
            useApifyProxy: true,
            apifyProxyGroups: ['RESIDENTIAL'],
            apifyProxyCountry: 'PK',
        });
        addTier('residential proxy (United States)', {
            useApifyProxy: true,
            apifyProxyGroups: ['RESIDENTIAL'],
            apifyProxyCountry: 'US',
        });
        addTier('Apify Proxy (datacenter)', { useApifyProxy: true });
    };

    const customUrls = Array.isArray(proxyInput?.proxyUrls)
        ? proxyInput.proxyUrls.filter((url) => typeof url === 'string' && url.trim())
        : [];

    // A group or country the user picked beats the default route; the rest of
    // the plan stays as recovery.
    const requestedGroups = proxyInput?.useApifyProxy ? proxyInput.apifyProxyGroups : undefined;
    const requestedCountry = proxyInput?.useApifyProxy ? proxyInput.apifyProxyCountry : undefined;

    if (customUrls.length > 0) {
        addTier('custom proxy', { proxyUrls: customUrls });
    } else if (proxyInput?.useApifyProxy === true || (Actor.isAtHome() && proxyInput?.useApifyProxy !== false)) {
        if (requestedGroups?.length || requestedCountry) {
            addTier('requested proxy', {
                useApifyProxy: true,
                ...(requestedGroups?.length ? { apifyProxyGroups: requestedGroups } : {}),
                ...(requestedCountry ? { apifyProxyCountry: requestedCountry } : {}),
            });
        }
        addApifyTiers();
    } else {
        addTier('direct connection', null);
    }

    if (Actor.isAtHome() && customUrls.length > 0) {
        addApifyTiers();
    }

    if (plan.length === 0) {
        plan.push({ label: 'direct connection', config: null });
    }

    return plan;
}

function createSession(plan) {
    return {
        plan,
        tierIndex: 0,
        attempt: 0,
        client: null,
        tierClients: new Map(),
        runKey: String(Actor.getEnv()?.actorRunId ?? Date.now())
            .replace(/[^a-zA-Z0-9]/g, '')
            .slice(0, 10),
    };
}

async function fetchPage(session, { keyword, offset }) {
    const body = new URLSearchParams({
        jobType: 'Default',
        'filters[q]': keyword,
        'filters[fpn]': String(offset),
        uid: '',
    }).toString();

    let lastReason = 'no attempt was made';
    const state = session;
    // One pass per route per cycle, so a spread-out block gets another chance.
    const maxAttempts = session.plan.length * CHALLENGE_CYCLES;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        state.attempt += 1;
        const tier = session.plan[session.tierIndex];

        try {
            const client = await getClient(session);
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

            const text = await response.text();
            const outcome = interpretResponse(response, text);

            if (outcome.ok) {
                if (attempt > 1) log.info(`Recovered at offset ${offset} on attempt ${attempt} using ${tier.label}.`);
                return outcome.payload;
            }

            lastReason = outcome.reason;
            if (outcome.permanent) {
                throw permanentError(`Request at offset ${offset} was rejected: ${outcome.reason}`);
            }

            log.warning(
                `Attempt ${attempt}/${maxAttempts} at offset ${offset} failed on ${tier.label}: ${outcome.reason}.`,
            );
            if (attempt === maxAttempts) break;
            if (outcome.challenge) await rotateRoute(session, outcome.retryAfterMs);
            else await backoff(attempt, outcome.retryAfterMs);
        } catch (error) {
            lastReason = shortError(error);
            if (error.permanent) throw error;
            if (attempt === maxAttempts) break;
            log.warning(`Attempt ${attempt}/${maxAttempts} at offset ${offset} failed on ${tier.label}: ${lastReason}`);
            // Timeouts and resets follow a challenge on this target, so they get
            // the same remedy: a new egress address.
            await rotateRoute(session, null);
        }
    }

    throw new Error(
        `No usable response for offset ${offset} after ${maxAttempts} attempts. Last failure: ${lastReason}`,
    );
}

async function getClient(session) {
    if (session.client) return session.client;

    const state = session;
    const tier = state.plan[state.tierIndex];

    let proxyUrl;
    if (tier.config) {
        let proxyConfiguration = state.tierClients.get(tier.label);
        if (!proxyConfiguration) {
            proxyConfiguration = await Actor.createProxyConfiguration(tier.config);
            state.tierClients.set(tier.label, proxyConfiguration);
        }
        const sessionId = `rozee_${state.runKey}_${state.tierIndex}_${state.attempt}`.slice(0, 48);
        proxyUrl = await proxyConfiguration.newUrl(sessionId);
    }

    state.client = new Impit({
        browser: 'chrome',
        timeout: REQUEST_TIMEOUT_MS,
        ...(proxyUrl ? { proxyUrl } : {}),
    });

    return state.client;
}

// A challenge lives on the egress address, so the next attempt needs a new one.
async function rotateRoute(session, retryAfterMs) {
    const state = session;
    state.client = null;

    if (state.tierIndex < state.plan.length - 1) {
        state.tierIndex += 1;
        log.info(`Switching to recovery route: ${state.plan[state.tierIndex].label}.`);
        const pauseMs = Math.max(ROUTE_PAUSE_MS, Math.min(Number(retryAfterMs) || 0, CHALLENGE_COOLDOWN_MS));
        await sleep(pauseMs + Math.floor(Math.random() * 500));
        return;
    }

    state.tierIndex = 0;
    const waitMs = Math.max(CHALLENGE_COOLDOWN_MS, Number.isFinite(retryAfterMs) ? retryAfterMs : 0);
    log.info(
        `Every route was challenged; waiting ${Math.round(waitMs / 1000)} s before another pass, starting with ${state.plan[0].label}.`,
    );
    await sleep(waitMs);
}

function backoff(attempt, retryAfterMs) {
    const hasRetryAfter = Number.isFinite(retryAfterMs) && retryAfterMs > 0;
    const exponential = Math.min(TRANSPORT_BACKOFF_MAX_MS, TRANSPORT_BACKOFF_BASE_MS * 2 ** (attempt - 1));
    const waitMs = hasRetryAfter ? Math.min(retryAfterMs, TRANSPORT_BACKOFF_MAX_MS) : exponential;
    return sleep(waitMs + Math.floor(Math.random() * 250));
}

function interpretResponse(response, text) {
    const { status } = response;
    const contentType = response.headers.get('content-type') ?? '';
    const retryAfterMs = parseRetryAfter(response.headers.get('retry-after'));
    const bodyStart = text.slice(0, 4000).toLowerCase();

    if (status === 403 || status >= 500) {
        const cfRay = response.headers.get('cf-ray');
        const reason = cfRay ? `HTTP ${status} (cf-ray ${cfRay})` : `HTTP ${status}`;
        return { ok: false, reason, retryAfterMs, challenge: status === 403 };
    }

    if (status === 429) {
        return { ok: false, reason: 'HTTP 429 rate limit', retryAfterMs, challenge: true };
    }

    if (BLOCK_MARKERS.some((marker) => bodyStart.includes(marker))) {
        return { ok: false, reason: 'anti-bot challenge page', retryAfterMs, challenge: true };
    }

    if (status < 200 || status >= 300) {
        return {
            ok: false,
            reason: `HTTP ${status}`,
            permanent: status >= 400 && status < 500 && status !== 408,
            retryAfterMs,
        };
    }

    if (!contentType.includes('json') && text.trimStart().startsWith('<')) {
        return { ok: false, reason: 'HTML instead of JSON', permanent: true, retryAfterMs };
    }

    let payload;
    try {
        payload = JSON.parse(text);
    } catch {
        return { ok: false, reason: 'invalid JSON', permanent: true, retryAfterMs };
    }

    const jobs = payload?.response?.jobs;
    const hasBasic = Array.isArray(jobs?.basic);
    const hasSponsored = Array.isArray(jobs?.sponsored);
    if (!jobs || (!hasBasic && !hasSponsored)) {
        const topKeys = payload && typeof payload === 'object' ? Object.keys(payload).slice(0, 6).join(', ') : 'none';
        const jobKeys = jobs && typeof jobs === 'object' ? Object.keys(jobs).slice(0, 6).join(', ') : 'none';
        return {
            ok: false,
            reason: `unexpected JSON shape (top: ${topKeys}; jobs: ${jobKeys})`,
            permanent: true,
            retryAfterMs,
        };
    }

    return { ok: true, payload };
}

function permanentError(message) {
    const error = new Error(message);
    error.permanent = true;
    return error;
}

function shortError(error) {
    const message = error instanceof Error ? error.message : String(error);
    const oneLine = message.replace(/\s+/g, ' ').trim();
    if (/Failed to connect|ConnectError|ConnectionRefused|ProxyError/i.test(oneLine)) return 'proxy connection failed';
    if (/TimedOut|TimeoutError|timeout/i.test(oneLine)) return 'request timed out';
    if (/Error reading response stream|Decode/i.test(oneLine)) return 'response stream interrupted';
    return oneLine.split(' Reason:')[0].slice(0, 200);
}

function parseRetryAfter(value) {
    if (!value) return null;
    const seconds = Number(value);
    if (Number.isFinite(seconds)) return seconds * 1000;
    const date = Date.parse(value);
    return Number.isFinite(date) ? Math.max(0, date - Date.now()) : null;
}

function mergeJobs(payload) {
    const basic = Array.isArray(payload?.response?.jobs?.basic) ? payload.response.jobs.basic : [];
    const sponsored = Array.isArray(payload?.response?.jobs?.sponsored) ? payload.response.jobs.sponsored : [];
    const seen = new Set();
    const merged = [];

    for (const job of [...basic, ...sponsored]) {
        const id = cleanText(job?.jid);
        if (!id || seen.has(id)) continue;
        seen.add(id);
        merged.push(job);
    }

    return merged;
}

function htmlToText(html) {
    if (!html) return '';
    return cleanText(
        String(html)
            .replace(/<\s*br\s*\/?>/gi, '\n')
            .replace(/<\/\s*(p|div|li|h[1-6])\s*>/gi, '\n')
            .replace(/<[^>]+>/g, ' ')
            .replace(/\n\s*\n+/g, '\n\n'),
    );
}

function normalizeLocation(city, locationRaw) {
    const combined = cleanText(`${city || ''} ${locationRaw || ''}`);
    const chunks = combined
        .split(',')
        .map((part) => cleanText(part))
        .filter((part) => part && !part.includes('[object') && !/^\d+$/.test(part));

    const seen = new Set();
    const normalized = [];
    for (const part of chunks) {
        const key = part.toLowerCase();
        if (seen.has(key)) continue;
        seen.add(key);
        normalized.push(part);
        if (normalized.length >= 3) break;
    }

    return normalized.join(', ');
}

function normalizeSkills(skillsValue) {
    if (Array.isArray(skillsValue)) {
        return skillsValue.map((skill) => cleanText(skill)).filter(Boolean);
    }

    if (typeof skillsValue === 'string') {
        return skillsValue
            .split(',')
            .map((skill) => cleanText(skill))
            .filter(Boolean);
    }

    return [];
}

function parseSalary(item) {
    const min = Number(item.salaryNHide_exact);
    const max = Number(item.salaryTHide_exact);
    const hasMin = Number.isFinite(min) && min > 0;
    const hasMax = Number.isFinite(max) && max > 0;
    const currency = cleanText(item.currency_unit) || 'PKR';

    let display = cleanText(item.salary);
    if (hasMin && hasMax && min !== max) {
        display = `${currency} ${min.toLocaleString()} - ${max.toLocaleString()}`;
    } else if (hasMin || hasMax) {
        display = `${currency} ${(hasMin ? min : max).toLocaleString()}`;
    }

    return {
        display,
        min: hasMin ? min : undefined,
        max: hasMax ? max : undefined,
        currency,
    };
}

function parseCoordinates(value) {
    const raw = Array.isArray(value) ? value[0] : value;
    if (raw === null || raw === undefined || String(raw).trim() === '') {
        return { latitude: undefined, longitude: undefined };
    }
    const [lat, lng] = String(raw).split(',');
    const latitude = Number(lat);
    const longitude = Number(lng);
    return {
        latitude: Number.isFinite(latitude) ? latitude : undefined,
        longitude: Number.isFinite(longitude) ? longitude : undefined,
    };
}

function sanitizeValue(value) {
    if (value === null || value === undefined) return undefined;

    if (typeof value === 'string') {
        const cleaned = cleanText(value);
        return cleaned || undefined;
    }

    if (Array.isArray(value)) {
        const sanitizedArray = value.map((entry) => sanitizeValue(entry)).filter((entry) => entry !== undefined);
        return sanitizedArray.length > 0 ? sanitizedArray : undefined;
    }

    if (typeof value === 'object') {
        const sanitizedEntries = Object.entries(value)
            .map(([key, entryValue]) => [key, sanitizeValue(entryValue)])
            .filter(([, entryValue]) => entryValue !== undefined);
        return sanitizedEntries.length > 0 ? Object.fromEntries(sanitizedEntries) : undefined;
    }

    return value;
}

function buildSourceFields(item) {
    return Object.fromEntries(
        Object.entries(item)
            .filter(([key]) => !DUPLICATE_SOURCE_FIELDS.has(key))
            .map(([key, value]) => [key, sanitizeValue(value)])
            .filter(([, value]) => value !== undefined),
    );
}

function mapJobRecord(item, scrapedAt) {
    const jobId = cleanText(item.jid || item.id || '');
    const permaLink = cleanText(item.permaLink || item.rozeePermaLink || '');
    const city = cleanText(item.city || item.city_exact);
    const descriptionHtml = item.description_raw || item.description || '';
    const salary = parseSalary(item);
    const coordinates = parseCoordinates(item.latlng);
    const companyLink = cleanText(item.companyLink);

    return {
        ...buildSourceFields(item),
        job_id: jobId,
        url: permaLink ? `${BASE_URL}/${permaLink}` : `${BASE_URL}/job/view/${jobId}`,
        title: cleanText(item.title || item.title_exact),
        company: cleanText(item.company || item.company_name || item.company_exact),
        company_url: companyLink ? `${BASE_URL}/${companyLink}` : undefined,
        company_logo: cleanText(item.company_image) || undefined,
        location: normalizeLocation(city, item.location),
        city,
        country: cleanText(item.country),
        latitude: coordinates.latitude,
        longitude: coordinates.longitude,
        salary: salary.display,
        salary_min: salary.min,
        salary_max: salary.max,
        salary_currency: salary.currency,
        contract_type: cleanText(item.type || item.type_exact || item.jobType),
        experience: cleanText(item.experience_text || item.experience || item.max_experience_text),
        skills: normalizeSkills(item.skills || item.skills_exact || item.skill_exact),
        description_html: descriptionHtml || undefined,
        description_text: htmlToText(descriptionHtml),
        date_posted: cleanText(item.created || item.displayDate || item.created_at),
        apply_by: cleanText(item.applyBy),
        is_sponsored: item.sponsored === true || item.sponsored === 'true',
        job_source: cleanText(item.jobSource),
        scraped_at: scrapedAt,
    };
}

function matchesLocationFilter(record, locationFilter) {
    if (!locationFilter) return true;
    return cleanText(record.location).toLowerCase().includes(locationFilter);
}

async function pushJobs(items, { seenJobIds, locationFilter, resultsWanted, totalSaved, scrapedAt }) {
    const remaining = resultsWanted - totalSaved;
    if (remaining <= 0) return 0;

    const mappedJobs = [];
    for (const item of items) {
        let record;
        try {
            record = mapJobRecord(item, scrapedAt);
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
