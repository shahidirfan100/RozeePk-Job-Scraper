import { Actor } from 'apify';
import log from '@apify/log';
import { Dataset, gotScraping } from 'crawlee';

const BASE_URL = 'https://www.rozee.pk';
const JOBS_PER_PAGE = 20;
const OMITTED_FIELDS = new Set(['webId', 'skill_exact', 'skills_exact']);
const DEFAULT_PROXY_CONFIGURATION = {
    useApifyProxy: true,
    apifyProxyGroups: ['RESIDENTIAL'],
};

const cleanText = (value) => {
    if (value === null || value === undefined) return '';
    return String(value).replace(/\s+/g, ' ').replace(/\u00A0/g, ' ').trim();
};

const htmlToText = (html) => {
    if (!html) return '';

    return cleanText(
        String(html)
            .replace(/<\s*br\s*\/?>/gi, '\n')
            .replace(/<\/\s*(p|div|li|h[1-6])\s*>/gi, '\n')
            .replace(/<[^>]+>/g, ' ')
            .replace(/\n\s*\n+/g, '\n\n')
    );
};

const parseNumber = (value, fallback) => {
    const num = Number(value);
    return Number.isFinite(num) && num > 0 ? num : fallback;
};

const normalizeLocation = (value) => {
    if (!value) return '';

    const chunks = String(value)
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
};

const buildSearchUrl = (keyword) => {
    const query = cleanText(keyword) || 'all';
    return `${BASE_URL}/job/jsearch/q/${encodeURIComponent(query)}`;
};

const extractToken = (html) => {
    const patterns = [
        /var\s+rzTkn\s*=\s*["']([^"']+)["']/i,
        /rzTkn\s*[:=]\s*["']([^"']+)["']/i,
    ];

    for (const pattern of patterns) {
        const match = html.match(pattern);
        if (match?.[1]) return cleanText(match[1]);
    }

    return null;
};

const extractJsonObjectAfterVariable = (html, variableName) => {
    const markerRegex = new RegExp(`var\\s+${variableName}\\s*=\\s*`, 'i');
    const markerMatch = markerRegex.exec(html);
    if (!markerMatch) return null;

    const markerIndex = markerMatch.index + markerMatch[0].length;
    const firstBrace = html.indexOf('{', markerIndex);
    if (firstBrace === -1) return null;

    let depth = 0;
    let inString = false;
    let stringChar = '';
    let escaped = false;

    for (let i = firstBrace; i < html.length; i++) {
        const ch = html[i];

        if (inString) {
            if (escaped) {
                escaped = false;
                continue;
            }
            if (ch === '\\') {
                escaped = true;
                continue;
            }
            if (ch === stringChar) {
                inString = false;
                stringChar = '';
            }
            continue;
        }

        if (ch === '"' || ch === "'") {
            inString = true;
            stringChar = ch;
            continue;
        }

        if (ch === '{') depth++;
        if (ch === '}') {
            depth--;
            if (depth === 0) {
                return html.slice(firstBrace, i + 1);
            }
        }
    }

    return null;
};

const extractApResp = (html) => {
    const jsonText = extractJsonObjectAfterVariable(html, 'apResp');
    if (!jsonText) return null;

    try {
        return JSON.parse(jsonText);
    } catch (error) {
        log.warning(`Failed to parse apResp JSON from HTML: ${error.message}`);
        return null;
    }
};

const getProxyUrl = async (proxyConfiguration, sessionId) => {
    if (!proxyConfiguration) return undefined;

    try {
        return await proxyConfiguration.newUrl(sessionId);
    } catch (error) {
        log.warning(`Failed to generate proxy URL: ${error.message}`);
        return undefined;
    }
};

const compactValue = (value) => {
    if (value === null || value === undefined) return undefined;

    if (typeof value === 'string') {
        const trimmed = cleanText(value);
        return trimmed === '' ? undefined : trimmed;
    }

    if (Array.isArray(value)) {
        const compactedItems = value
            .map((item) => compactValue(item))
            .filter((item) => item !== undefined);

        return compactedItems.length > 0 ? compactedItems : undefined;
    }

    if (typeof value === 'object') {
        const compactedObject = {};

        for (const [key, nestedValue] of Object.entries(value)) {
            const compactedNested = compactValue(nestedValue);
            if (compactedNested !== undefined) {
                compactedObject[key] = compactedNested;
            }
        }

        return Object.keys(compactedObject).length > 0 ? compactedObject : undefined;
    }

    return value;
};

const collectBaseFields = (item) => {
    const record = {};

    for (const [key, value] of Object.entries(item)) {
        if (OMITTED_FIELDS.has(key)) continue;
        if (value === null || value === undefined || value === '') continue;
        record[key] = value;
    }

    return record;
};

const mapJobRecord = (item, locationFilter) => {
    const base = collectBaseFields(item);

    const jobId = String(item.jid || item.id || '');
    const permaLink = item.permaLink || item.rozeePermaLink || '';
    const url = permaLink ? `${BASE_URL}/${permaLink}` : `${BASE_URL}/job/view/${jobId}`;

    const locationRaw = cleanText(item.city || item.location || (Array.isArray(item.city_exact) ? item.city_exact.join(', ') : ''));
    const location = normalizeLocation(locationRaw);

    if (locationFilter) {
        const normalizedFilter = locationFilter.toLowerCase();
        if (!location.toLowerCase().includes(normalizedFilter)) {
            return null;
        }
    }

    let salary = '';
    if (item.salaryNHide_exact || item.salaryTHide_exact) {
        const min = item.salaryNHide_exact;
        const max = item.salaryTHide_exact;
        const currency = cleanText(item.currency_unit) || 'PKR';
        if (min && max && min !== max) {
            salary = `${currency} ${Number(min).toLocaleString()} - ${Number(max).toLocaleString()}`;
        } else if (min || max) {
            salary = `${currency} ${Number(min || max).toLocaleString()}`;
        }
    } else if (item.salary) {
        salary = cleanText(item.salary);
    }

    const record = {
        ...base,
        source: 'rozee.pk',
        job_id: jobId,
        url,
        title: cleanText(item.title || item.title_exact || ''),
        company: cleanText(item.company || item.company_name || item.company_exact || ''),
        location,
        salary,
        contract_type: cleanText(item.type || item.type_exact || item.jobType || ''),
        experience: cleanText(item.experience_text || item.experience || item.max_experience_text || ''),
        skills: Array.isArray(item.skills) ? item.skills : [],
        description_html: item.description_raw || item.description || null,
        description_text: htmlToText(item.description_raw || item.description || ''),
        date_posted: cleanText(item.created || item.displayDate || item.created_at || ''),
        scraped_at: new Date().toISOString(),
    };

    return compactValue(record);
};

const fetchSearchPageHtml = async ({ pageUrl, refererUrl, proxyUrl }) => {
    const response = await gotScraping({
        url: pageUrl,
        method: 'GET',
        proxyUrl,
        headers: {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
            Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
            ...(refererUrl ? { Referer: refererUrl } : {}),
        },
        timeout: { request: 30000 },
    });

    return response.body;
};

const fetchJobsPage = async ({
    searchUrl,
    keyword,
    offset,
    token,
    proxyUrl,
}) => {
    const body = new URLSearchParams({
        jobType: 'Default',
        'filters[q]': keyword || 'all',
        'filters[fpn]': String(offset),
        uid: '',
        rzTkn: token,
    }).toString();

    const response = await gotScraping({
        url: `${BASE_URL}/services/job/jobSearch`,
        method: 'POST',
        proxyUrl,
        headers: {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36',
            Accept: 'application/json, text/javascript, */*; q=0.01',
            'Accept-Language': 'en-US,en;q=0.9',
            'X-Requested-With': 'XMLHttpRequest',
            'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
            Referer: offset === 0 ? searchUrl : `${searchUrl}/fpn/${offset}`,
        },
        body,
        timeout: { request: 30000 },
    });

    const bodyText = String(response.body || '');

    try {
        return JSON.parse(bodyText);
    } catch {
        const apResp = extractApResp(bodyText);
        if (apResp?.response?.jobs?.basic) return apResp;

        throw new Error(`Unexpected non-JSON response (${bodyText.slice(0, 120).replace(/\s+/g, ' ')})`);
    }
};

const fetchJobsPageFromHtml = async ({ searchUrl, offset, proxyUrl }) => {
    const pageUrl = offset === 0 ? searchUrl : `${searchUrl}/fpn/${offset}`;
    const html = await fetchSearchPageHtml({
        pageUrl,
        refererUrl: searchUrl,
        proxyUrl,
    });

    return extractApResp(html);
};

await Actor.init();

const input = (await Actor.getInput()) || {};
const {
    keyword = '',
    location = '',
    results_wanted: resultsWantedRaw = 20,
    proxyConfiguration,
} = input;

const resultsWanted = parseNumber(resultsWantedRaw, 20);
const maxPages = Math.max(1, Math.ceil(resultsWanted / JOBS_PER_PAGE));
const normalizedKeyword = cleanText(keyword);
const searchKeyword = normalizedKeyword || 'all';
const locationFilter = cleanText(location);

log.info(`RozeePk scraper start | target=${resultsWanted} keyword="${searchKeyword}" location="${locationFilter || 'all'}" auto_pages=${maxPages}`);

let proxyConfig;
try {
    proxyConfig = await Actor.createProxyConfiguration(proxyConfiguration || DEFAULT_PROXY_CONFIGURATION);
} catch (error) {
    log.warning(`Proxy initialization failed, continuing without proxy: ${error.message}`);
    proxyConfig = undefined;
}

const proxySessionId = proxyConfig
    ? `rozee_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`
    : undefined;

const searchUrl = buildSearchUrl(normalizedKeyword);
const runProxyUrl = await getProxyUrl(proxyConfig, proxySessionId);

let searchPageHtml = '';
try {
    searchPageHtml = await fetchSearchPageHtml({
        pageUrl: searchUrl,
        refererUrl: undefined,
        proxyUrl: runProxyUrl,
    });
} catch (error) {
    log.error(`Failed to fetch search page: ${error.message}`);
    await Actor.exit();
}

const token = extractToken(searchPageHtml) || '';
const initialApResp = extractApResp(searchPageHtml);

if (token) {
    log.info('Token extracted. Using API mode.');
} else {
    log.warning('Could not extract rzTkn. Trying API mode without token, with HTML fallback enabled.');
}

const seenJobIds = new Set();
let totalSaved = 0;

for (let pageIndex = 0; pageIndex < maxPages; pageIndex++) {
    if (totalSaved >= resultsWanted) break;

    const offset = pageIndex * JOBS_PER_PAGE;

    log.info(`Fetching page ${pageIndex + 1}/${maxPages} (offset=${offset})`);

    let payload;
    try {
        payload = await fetchJobsPage({
            searchUrl,
            keyword: searchKeyword,
            offset,
            token,
            proxyUrl: runProxyUrl,
        });
    } catch (error) {
        log.warning(`API request failed at offset ${offset}: ${error.message}. Trying HTML fallback.`);
        try {
            payload = pageIndex === 0 && initialApResp
                ? initialApResp
                : await fetchJobsPageFromHtml({
                    searchUrl,
                    offset,
                    proxyUrl: runProxyUrl,
                });
        } catch (fallbackError) {
            log.error(`HTML fallback failed at offset ${offset}: ${fallbackError.message}`);
            break;
        }
    }

    const jobs = payload?.response?.jobs?.basic || [];
    const totalAvailable = payload?.response?.numFound || 0;

    if (!Array.isArray(jobs) || jobs.length === 0) {
        log.info('No more jobs returned by API; stopping pagination.');
        break;
    }

    const pageBatch = [];
    let added = 0;

    for (const item of jobs) {
        if (totalSaved >= resultsWanted) break;

        const jobId = String(item.jid || item.id || item.permaLink || item.title || '');
        if (!jobId || seenJobIds.has(jobId)) continue;

        const mapped = mapJobRecord(item, locationFilter);
        if (!mapped || !mapped.title) continue;

        seenJobIds.add(jobId);
        pageBatch.push(mapped);
        totalSaved++;
        added++;
    }

    if (pageBatch.length > 0) {
        await Dataset.pushData(pageBatch);
    }

    log.info(`Page ${pageIndex + 1}: received=${jobs.length}, added=${added}, total=${totalSaved}/${resultsWanted}, available=${totalAvailable}`);

    const reachedEnd = offset + jobs.length >= totalAvailable;
    if (reachedEnd) {
        log.info('Reached last available API page.');
        break;
    }
}

if (totalSaved === 0) {
    log.warning('No jobs scraped.');
} else {
    log.info(`Saved ${totalSaved} jobs to dataset.`);
}

await Actor.exit();
