import { readFile } from 'node:fs/promises';

import { Actor, log } from 'apify';
import { Impit } from 'impit';

await Actor.init();

const BASE_URL = 'https://www.rozee.pk';
const API_URL = `${BASE_URL}/services/job/jobSearch`;
const JOBS_PER_PAGE = 20;
const DEFAULT_RESULTS_WANTED = 20;
const MAX_API_ATTEMPTS = 4;
const REQUEST_TIMEOUT_MS = 30000;
const BLOCK_TEXT_PATTERNS = ['Just a moment...', 'challenge-running', 'Access denied'];
const DUPLICATE_SOURCE_FIELDS = new Set(['description', 'description_raw']);

let requestContext;
let runError;

try {
    const input = await loadInputWithFallback();
    const {
        keyword = '',
        location: locationFilter = '',
        results_wanted: rawResultsWanted = DEFAULT_RESULTS_WANTED,
        proxyConfiguration: inputProxyConfig,
    } = input;

    const keywordInput = cleanText(keyword);
    const requestedKeyword = keywordInput || 'all';
    const apiKeyword = keywordInput.toLowerCase() === 'all' ? '' : keywordInput;
    const normalizedLocationFilter = cleanText(locationFilter).toLowerCase();
    const numericResultsWanted = Number(rawResultsWanted);
    const resultsWanted = Number.isFinite(numericResultsWanted)
        ? Math.max(1, Math.floor(numericResultsWanted))
        : DEFAULT_RESULTS_WANTED;

    const hasCustomProxyUrls = Array.isArray(inputProxyConfig?.proxyUrls) && inputProxyConfig.proxyUrls.length > 0;
    let proxyConfiguration;

    if (hasCustomProxyUrls || (inputProxyConfig?.useApifyProxy && Actor.isAtHome())) {
        proxyConfiguration = await Actor.createProxyConfiguration(inputProxyConfig);
    } else if (inputProxyConfig?.useApifyProxy && !Actor.isAtHome()) {
        log.info('Local run detected: skipping Apify Proxy because no local proxy credentials were provided.');
    }

    requestContext = await createRequestContext(proxyConfiguration);

    log.info(`Starting RozeePk API scraper for keyword "${requestedKeyword}" with target ${resultsWanted}.`);
    if (requestContext.proxyUrl) {
        log.info('Using the configured proxy for the direct JSON API session.');
    } else {
        log.info('Using direct cloud egress for the public JSON API.');
    }

    const seenJobIds = new Set();
    let totalSaved = 0;
    let totalAvailable;

    for (let offset = 0; totalSaved < resultsWanted; offset += JOBS_PER_PAGE) {
        if (Number.isFinite(totalAvailable) && totalAvailable > 0 && offset >= totalAvailable) {
            log.info(`Reached site-reported end of results at offset ${offset}.`);
            break;
        }

        const payload = await fetchApiPayload(requestContext, {
            keyword: apiKeyword,
            offset,
        });

        totalAvailable = getTotalAvailable(payload);
        if (offset === 0) {
            log.info(`API reports ${totalAvailable || 'no'} matching jobs for this query.`);
        }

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
    }

    if (totalSaved < resultsWanted) {
        log.info(`Finished with ${totalSaved} jobs because the API had no more matching results or the location filter excluded the remainder.`);
    } else {
        log.info(`Finished with the requested ${totalSaved} jobs.`);
    }
} catch (error) {
    runError = error instanceof Error ? error : new Error(String(error));
    log.error(`RozeePk scraper failed: ${runError.message}`);
    log.exception(runError, 'Run ended with an error after bounded recovery attempts.');
    process.exitCode = 1;
} finally {
    if (requestContext) await closeRequestContext(requestContext);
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
            .filter(([key]) => !DUPLICATE_SOURCE_FIELDS.has(key))
            .map(([key, value]) => [key, sanitizeValue(value)])
            .filter(([, value]) => value !== undefined),
    );
}

function mapJobRecord(item) {
    const jobId = cleanText(item.jid || item.id || '');
    const permaLink = cleanText(item.permaLink || item.rozeePermaLink || '');
    const city = cleanText(item.city || item.city_exact);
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
    return Array.isArray(payload?.response?.jobs?.basic) ? payload.response.jobs.basic : [];
}

function getTotalAvailable(payload) {
    const total = Number(payload?.response?.numFound);
    return Number.isFinite(total) ? total : 0;
}

function isBlockResponse(bodyText) {
    const normalizedBody = String(bodyText).toLowerCase();
    return BLOCK_TEXT_PATTERNS.some((pattern) => normalizedBody.includes(pattern.toLowerCase()));
}

function isHtmlResponse(bodyText) {
    return /^\s*<(?:!doctype\s+html|html\b)/i.test(String(bodyText));
}

async function createRequestContext(proxyConfiguration) {
    const proxyUrl = proxyConfiguration ? await proxyConfiguration.newUrl() : undefined;
    return {
        proxyConfiguration,
        proxyUrl,
        client: createImpitClient(proxyUrl),
    };
}

function createImpitClient(proxyUrl) {
    return new Impit({
        browser: 'chrome',
        ignoreTlsErrors: true,
        ...(proxyUrl ? { proxyUrl } : {}),
    });
}

async function closeRequestContext(context) {
    context.client = null;
}

async function rotateProxyClient(context) {
    if (!context.proxyConfiguration) return;

    context.proxyUrl = await context.proxyConfiguration.newUrl();
    context.client = createImpitClient(context.proxyUrl);
}

async function sendRequest(context, body) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

    try {
        const response = await context.client.fetch(API_URL, {
            method: 'POST',
            headers: {
                'content-type': 'application/x-www-form-urlencoded; charset=UTF-8',
            },
            body,
            redirect: 'follow',
            signal: controller.signal,
        });

        return {
            statusCode: response.status,
            body: await response.text(),
        };
    } finally {
        clearTimeout(timeout);
    }
}

async function fetchApiPayload(context, { keyword: currentKeyword, offset }) {
    const body = new URLSearchParams({
        jobType: 'Default',
        'filters[q]': currentKeyword,
        'filters[fpn]': String(offset),
        uid: '',
    }).toString();

    for (let attempt = 1; attempt <= MAX_API_ATTEMPTS; attempt++) {
        let response;
        try {
            response = await sendRequest(context, body);
        } catch (error) {
            if (attempt === MAX_API_ATTEMPTS) {
                throw new Error(`API request at offset ${offset} failed: ${error.message}`);
            }

            const wait = attempt * 750;
            log.warning(`API transport retry ${attempt}/${MAX_API_ATTEMPTS} at offset ${offset}; retrying in ${wait}ms.`);
            await sleep(wait);
            continue;
        }

        const bodyText = response.body || '';
        const temporaryFailure = response.statusCode === 403
            || response.statusCode === 429
            || response.statusCode >= 500
            || isHtmlResponse(bodyText)
            || isBlockResponse(bodyText);

        if (!temporaryFailure && response.statusCode >= 200 && response.statusCode < 300) {
            try {
                const payload = JSON.parse(bodyText);
                if (!payload?.response || !Array.isArray(payload.response?.jobs?.basic)) {
                    throw new Error('JSON response did not contain response.jobs.basic.');
                }
                return payload;
            } catch (error) {
                if (attempt === MAX_API_ATTEMPTS) {
                    throw new Error(`API response at offset ${offset} was not usable JSON: ${error.message}`);
                }

                log.warning(`API parse/schema retry ${attempt}/${MAX_API_ATTEMPTS} at offset ${offset}.`);
                await recoverFromTemporaryFailure(context, attempt, offset, 'invalid JSON or schema');
                continue;
            }
        }

        if (attempt === MAX_API_ATTEMPTS) {
            throw new Error(`Rozee API failed at offset ${offset} after ${MAX_API_ATTEMPTS} attempts (status ${response.statusCode}).`);
        }

        const reason = temporaryFailure ? `temporary response ${response.statusCode}` : `unexpected response ${response.statusCode}`;
        log.warning(`API retry ${attempt}/${MAX_API_ATTEMPTS} at offset ${offset}: ${reason}.`);
        await recoverFromTemporaryFailure(context, attempt, offset, reason);
    }

    throw new Error(`Unexpected API retry flow at offset ${offset}.`);
}

async function recoverFromTemporaryFailure(context, attempt, offset, reason) {
    if (context.proxyConfiguration) {
        try {
            await rotateProxyClient(context);
            log.info(`Rotated the configured proxy session after ${reason} at offset ${offset}.`);
        } catch (error) {
            log.warning(`Proxy rotation failed at offset ${offset}: ${error.message}`);
        }
    }

    const wait = attempt * 1000;
    await sleep(wait);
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

if (runError) process.exitCode = 1;
