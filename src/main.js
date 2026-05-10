import { readFile } from 'node:fs/promises';

import { Actor, log } from 'apify';
import { gotScraping } from 'got-scraping';
import { CookieJar } from 'tough-cookie';

await Actor.init();

const BASE_URL = 'https://www.rozee.pk';
const JOBS_PER_PAGE = 20;
const DEFAULT_RESULTS_WANTED = 20;
const BLOCK_TEXT_PATTERNS = ['Just a moment...', 'challenge-running', 'Access denied'];
const MAX_BOOTSTRAP_ATTEMPTS = 5;
const BROWSER_PROFILES = [
    {
        userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36',
        secChUa: '"Chromium";v="136", "Google Chrome";v="136", "Not.A/Brand";v="99"',
        secChUaMobile: '?0',
        secChUaPlatform: '"Windows"',
    },
    {
        userAgent: 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36',
        secChUa: '"Chromium";v="136", "Google Chrome";v="136", "Not.A/Brand";v="99"',
        secChUaMobile: '?0',
        secChUaPlatform: '"Linux"',
    },
    {
        userAgent: 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:138.0) Gecko/20100101 Firefox/138.0',
        secChUa: undefined,
        secChUaMobile: undefined,
        secChUaPlatform: undefined,
    },
];

try {
    const input = await loadInputWithFallback();
    const {
        keyword = '',
        location: locationFilter = '',
        results_wanted: rawResultsWanted = DEFAULT_RESULTS_WANTED,
        proxyConfiguration: inputProxyConfig,
    } = input;

    const requestedKeyword = cleanText(keyword) || 'all';
    const normalizedLocationFilter = cleanText(locationFilter).toLowerCase();
    const resultsWanted = Number.isFinite(Number(rawResultsWanted))
        ? Math.max(1, Number(rawResultsWanted))
        : DEFAULT_RESULTS_WANTED;

    const proxyConfiguration = await Actor.createProxyConfiguration(inputProxyConfig || {
        useApifyProxy: true,
        apifyProxyGroups: ['RESIDENTIAL'],
    });

    const requestContext = {
        proxyConfiguration,
        proxyUrl: undefined,
        cookieJar: new CookieJar(),
        searchUrl: '',
        searchUrls: buildSearchUrlVariants(requestedKeyword),
        rzTkn: '',
        browserProfile: BROWSER_PROFILES[0],
    };
    requestContext.searchUrl = requestContext.searchUrls[0];

    log.info(`Starting RozeePk API scraper for keyword "${requestedKeyword}" with target ${resultsWanted}.`);

    const bootstrap = await loadBootstrap(requestContext, {
        keyword: requestedKeyword,
        forceNewIdentity: true,
    });

    const { initialPayload } = bootstrap;
    const totalAvailable = Number(initialPayload?.response?.numFound || 0);
    log.info(`Bootstrap ready. API reports ${totalAvailable || 'unknown'} total jobs for this query.`);

    const seenJobIds = new Set();
    let totalSaved = 0;

    const initialJobs = getJobsFromPayload(initialPayload);
    totalSaved += await pushJobs(initialJobs, {
        seenJobIds,
        normalizedLocationFilter,
        resultsWanted,
        totalSaved,
    });
    log.info(`Initial page saved ${totalSaved} jobs.`);

    for (let offset = JOBS_PER_PAGE; totalSaved < resultsWanted; offset += JOBS_PER_PAGE) {
        if (totalAvailable > 0 && offset >= totalAvailable) {
            log.info(`Reached site-reported end of results at offset ${offset}.`);
            break;
        }

        await sleep(900 + Math.floor(Math.random() * 500));

        const payload = await fetchApiPayload(requestContext, {
            keyword: requestedKeyword,
            offset,
            referer: requestContext.searchUrl,
        });

        const jobs = getJobsFromPayload(payload);
        if (jobs.length === 0) {
            log.info(`No more jobs found at offset ${offset}.`);
            break;
        }

        const savedCount = await pushJobs(jobs, {
            seenJobIds,
            normalizedLocationFilter,
            resultsWanted,
            totalSaved,
        });

        totalSaved += savedCount;
        log.info(`Processed offset ${offset}: received ${jobs.length}, saved ${savedCount}, total ${totalSaved}/${resultsWanted}.`);

        if (jobs.length < JOBS_PER_PAGE) {
            log.info(`Last partial page reached at offset ${offset}.`);
            break;
        }
    }

    if (totalSaved < resultsWanted) {
        log.info(`Finished with ${totalSaved} jobs because the API had no more matching results.`);
    } else {
        log.info(`Finished with the requested ${totalSaved} jobs.`);
    }
} catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    log.error(`Run ended with handled error: ${message}`);
    log.exception(error, 'RozeePk scraper failed after retry attempts.');
} finally {
    await Actor.exit();
}

function cleanText(value) {
    if (value === null || value === undefined) return '';
    return String(value).replace(/\s+/g, ' ').replace(/\u00A0/g, ' ').trim();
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

function normalizeSalary(item) {
    const min = Number(item.salaryNHide_exact);
    const max = Number(item.salaryTHide_exact);
    const hasMin = Number.isFinite(min) && min > 0;
    const hasMax = Number.isFinite(max) && max > 0;
    const currency = cleanText(item.currency_unit) || 'PKR';

    if (hasMin && hasMax && min !== max) {
        return `${currency} ${min.toLocaleString()} - ${max.toLocaleString()}`;
    }

    if (hasMin || hasMax) {
        return `${currency} ${(hasMin ? min : max).toLocaleString()}`;
    }

    return cleanText(item.salary);
}

function sanitizeValue(value) {
    if (value === null || value === undefined) return undefined;

    if (typeof value === 'string') {
        const cleaned = cleanText(value);
        return cleaned || undefined;
    }

    if (Array.isArray(value)) {
        const sanitizedArray = value
            .map((entry) => sanitizeValue(entry))
            .filter((entry) => entry !== undefined);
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
            .map(([key, value]) => [key, sanitizeValue(value)])
            .filter(([, value]) => value !== undefined),
    );
}

function mapJobRecord(item) {
    const jobId = cleanText(item.jid || item.id || '');
    const permaLink = cleanText(item.permaLink || item.rozeePermaLink || '');
    const city = cleanText(item.city);
    const location = normalizeLocation(city, item.location);
    const descriptionHtml = item.description_raw || item.description || '';
    const sourceFields = buildSourceFields(item);

    return {
        ...sourceFields,
        job_id: jobId,
        url: permaLink ? `${BASE_URL}/${permaLink}` : `${BASE_URL}/job/view/${jobId}`,
        title: cleanText(item.title || item.title_exact),
        company: cleanText(item.company || item.company_name || item.company_exact),
        location,
        salary: normalizeSalary(item),
        contract_type: cleanText(item.type || item.type_exact || item.jobType),
        experience: cleanText(item.experience_text || item.experience || item.max_experience_text),
        skills: normalizeSkills(item.skills || item.skills_exact || item.skill_exact),
        description_html: descriptionHtml || undefined,
        description_text: htmlToText(descriptionHtml),
        date_posted: cleanText(item.created || item.displayDate || item.created_at),
        scraped_at: new Date().toISOString(),
    };
}

function matchesLocationFilter(record, normalizedFilter) {
    if (!normalizedFilter) return true;
    return cleanText(record.location).toLowerCase().includes(normalizedFilter);
}

function getJobsFromPayload(payload) {
    return payload?.response?.jobs?.basic || [];
}

function isBlockResponse(bodyText) {
    return BLOCK_TEXT_PATTERNS.some((pattern) => bodyText.includes(pattern));
}

function extractBootstrapData(html) {
    const rzTkn = html.match(/var\s+rzTkn\s*=\s*["']([^"']+)["']/i)?.[1];
    const apRespText = html.match(/var\s+apResp\s*=\s*({.*?});/s)?.[1];

    if (!rzTkn) {
        throw new Error('rzTkn not found in search page HTML.');
    }

    if (!apRespText) {
        throw new Error('apResp not found in search page HTML.');
    }

    return {
        rzTkn,
        initialPayload: JSON.parse(apRespText),
    };
}

async function rotateIdentity(context) {
    context.cookieJar = new CookieJar();
    context.proxyUrl = context.proxyConfiguration ? await context.proxyConfiguration.newUrl() : undefined;
}

async function sendRequest(context, options) {
    return gotScraping({
        cookieJar: context.cookieJar,
        proxyUrl: context.proxyUrl,
        http2: false,
        throwHttpErrors: false,
        retry: { limit: 0 },
        timeout: { request: 30000 },
        https: { rejectUnauthorized: true },
        ...options,
    });
}

async function loadBootstrap(context, { keyword: currentKeyword, forceNewIdentity = false }) {
    const maxAttempts = forceNewIdentity ? MAX_BOOTSTRAP_ATTEMPTS : Math.max(2, MAX_BOOTSTRAP_ATTEMPTS - 2);
    let lastError;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        await rotateIdentity(context);
        context.browserProfile = BROWSER_PROFILES[(attempt - 1) % BROWSER_PROFILES.length];
        context.searchUrl = context.searchUrls[(attempt - 1) % context.searchUrls.length];

        const response = await sendRequest(context, {
            url: context.searchUrl,
            headers: buildBootstrapHeaders(context.browserProfile),
        });

        const blocked = response.statusCode !== 200 || isBlockResponse(response.body || '');
        if (!blocked) {
            try {
                const bootstrapData = extractBootstrapData(response.body);
                context.rzTkn = bootstrapData.rzTkn;
                return bootstrapData;
            } catch (error) {
                lastError = new Error(`Bootstrap parse failed on attempt ${attempt}: ${error.message}`);
                log.warning(lastError.message);
            }
        } else {
            lastError = new Error(
                `Bootstrap blocked for keyword "${currentKeyword}" on attempt ${attempt}/${maxAttempts} with status ${response.statusCode}.`,
            );
            log.warning(lastError.message);
        }

        if (attempt < maxAttempts) {
            await sleep(900 + Math.floor(Math.random() * 600));
        }
    }

    throw lastError || new Error(`Bootstrap failed for keyword "${currentKeyword}".`);
}

async function refreshBootstrap(context, keywordForLog, reason) {
    log.warning(`Refreshing session after ${reason}.`);
    return loadBootstrap(context, { keyword: keywordForLog, forceNewIdentity: true });
}

async function fetchApiPayload(context, { keyword: currentKeyword, offset, referer }) {
    for (let attempt = 1; attempt <= 2; attempt++) {
        const response = await sendRequest(context, {
            url: `${BASE_URL}/services/job/jobSearch`,
            method: 'POST',
            headers: {
                accept: 'application/json, text/javascript, */*; q=0.01',
                'accept-language': 'en-US,en;q=0.9',
                'content-type': 'application/x-www-form-urlencoded; charset=UTF-8',
                origin: BASE_URL,
                referer,
                'user-agent': context.browserProfile.userAgent,
                'x-requested-with': 'XMLHttpRequest',
                ...(context.browserProfile.secChUa ? { 'sec-ch-ua': context.browserProfile.secChUa } : {}),
                ...(context.browserProfile.secChUaMobile ? { 'sec-ch-ua-mobile': context.browserProfile.secChUaMobile } : {}),
                ...(context.browserProfile.secChUaPlatform ? { 'sec-ch-ua-platform': context.browserProfile.secChUaPlatform } : {}),
            },
            body: new URLSearchParams({
                jobType: 'Default',
                'filters[q]': currentKeyword,
                'filters[fpn]': String(offset),
                uid: '',
                rzTkn: context.rzTkn,
            }).toString(),
        });

        const bodyText = response.body || '';
        const blocked = response.statusCode === 403
            || response.statusCode === 429
            || bodyText.startsWith('<!DOCTYPE html>')
            || isBlockResponse(bodyText);

        if (!blocked) {
            try {
                return JSON.parse(bodyText);
            } catch (error) {
                throw new Error(`API response at offset ${offset} was not valid JSON: ${error.message}`);
            }
        }

        if (attempt === 2) {
            throw new Error(`Rozee API stayed blocked at offset ${offset} after session refresh.`);
        }

        await refreshBootstrap(context, currentKeyword, `blocked API response at offset ${offset}`);
        await sleep(1200);
    }

    throw new Error(`Unexpected API retry flow at offset ${offset}.`);
}

function buildBootstrapHeaders(browserProfile) {
    return {
        accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
        'accept-language': 'en-US,en;q=0.9',
        'cache-control': 'no-cache',
        pragma: 'no-cache',
        'upgrade-insecure-requests': '1',
        'user-agent': browserProfile.userAgent,
        ...(browserProfile.secChUa ? { 'sec-ch-ua': browserProfile.secChUa } : {}),
        ...(browserProfile.secChUaMobile ? { 'sec-ch-ua-mobile': browserProfile.secChUaMobile } : {}),
        ...(browserProfile.secChUaPlatform ? { 'sec-ch-ua-platform': browserProfile.secChUaPlatform } : {}),
    };
}

function buildSearchUrlVariants(keyword) {
    const cleanedKeyword = cleanText(keyword) || 'all';
    const encodedKeyword = encodeURIComponent(cleanedKeyword);
    const plusKeyword = cleanedKeyword.trim().split(/\s+/).join('+');

    return [
        `${BASE_URL}/job/jsearch/q/${encodedKeyword}/`,
        `${BASE_URL}/job/jsearch/q/${encodedKeyword}`,
        `${BASE_URL}/job/jsearch/q/${plusKeyword}`,
        `${BASE_URL}/job/jsearch/q/${plusKeyword}/`,
    ];
}

async function pushJobs(items, {
    seenJobIds: seenIds,
    normalizedLocationFilter: locationFilterText,
    resultsWanted: maxResults,
    totalSaved: currentTotal,
}) {
    const remaining = maxResults - currentTotal;
    if (remaining <= 0) return 0;

    const mappedJobs = [];
    for (const item of items) {
        const record = mapJobRecord(item);
        const dedupeKey = record.job_id || record.url;

        if (!dedupeKey || seenIds.has(dedupeKey)) continue;
        if (!matchesLocationFilter(record, locationFilterText)) continue;

        seenIds.add(dedupeKey);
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

async function loadInputWithFallback() {
    const actorInput = (await Actor.getInput()) || {};
    if (Object.keys(actorInput).length > 0) {
        return actorInput;
    }

    try {
        const localInputRaw = await readFile('INPUT.json', 'utf8');
        const localInput = JSON.parse(localInputRaw);
        if (localInput && typeof localInput === 'object') {
            log.info('Using INPUT.json fallback because Actor input was empty.');
            return localInput;
        }
    } catch (error) {
        log.warning(`INPUT.json fallback could not be used: ${error.message}`);
    }

    return {};
}
