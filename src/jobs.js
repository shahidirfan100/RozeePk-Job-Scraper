// Response interpretation and record mapping for the Rozee search API.
// Kept apart from the Actor flow so both can be tested without Apify running.

const BLOCK_MARKERS = ['just a moment', 'challenge-platform', 'cf_chl', 'attention required', 'access denied'];

// Rozee sends the description twice; both copies would duplicate every row.
const DUPLICATE_SOURCE_FIELDS = new Set(['description', 'description_raw']);

export function cleanText(value) {
    if (value === null || value === undefined) return '';
    return String(value)
        .replace(/\s+/g, ' ')
        .replace(/\u00A0/g, ' ')
        .trim();
}

export function parseRetryAfter(value) {
    if (!value) return null;
    const seconds = Number(value);
    if (Number.isFinite(seconds)) return seconds * 1000;
    const date = Date.parse(value);
    return Number.isFinite(date) ? Math.max(0, date - Date.now()) : null;
}

// Decides whether a response is data, worth another address, or a dead end.
// 403 is Cloudflare's challenge here, not a permanent refusal: a fresh proxy
// address usually answers, so it stays retryable.
export function interpretResponse(response, text) {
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
        return { ok: false, reason: 'HTTP 429 rate limit', retryAfterMs, rateLimited: true };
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

export function permanentError(message) {
    const error = new Error(message);
    error.permanent = true;
    return error;
}

export function shortError(error) {
    const message = error instanceof Error ? error.message : String(error);
    const oneLine = message.replace(/\s+/g, ' ').trim();
    if (/Failed to connect|ConnectError|ConnectionRefused|ProxyError|proxy connection/i.test(oneLine)) {
        return 'proxy connection failed';
    }
    if (/TimedOut|TimeoutError|timeout/i.test(oneLine)) return 'request timed out';
    if (/Error reading response stream|Decode/i.test(oneLine)) return 'response stream interrupted';
    return oneLine.split(' Reason:')[0].slice(0, 200);
}

export function mergeJobs(payload) {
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

export function htmlToText(html) {
    if (!html) return '';
    return cleanText(
        String(html)
            .replace(/<\s*br\s*\/?>/gi, '\n')
            .replace(/<\/\s*(p|div|li|h[1-6])\s*>/gi, '\n')
            .replace(/<[^>]+>/g, ' ')
            .replace(/\n\s*\n+/g, '\n\n'),
    );
}

export function normalizeLocation(city, locationRaw) {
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

export function normalizeSkills(skillsValue) {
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

export function parseSalary(item) {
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

export function parseCoordinates(value) {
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

export function sanitizeValue(value) {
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

export function mapJobRecord(item, baseUrl, scrapedAt) {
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
        url: permaLink ? `${baseUrl}/${permaLink}` : `${baseUrl}/job/view/${jobId}`,
        title: cleanText(item.title || item.title_exact),
        company: cleanText(item.company || item.company_name || item.company_exact),
        company_url: companyLink ? `${baseUrl}/${companyLink}` : undefined,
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

export function matchesLocationFilter(record, locationFilter) {
    if (!locationFilter) return true;
    return cleanText(record.location).toLowerCase().includes(locationFilter);
}
