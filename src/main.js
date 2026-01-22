import { Actor, log } from 'apify';
import { PlaywrightCrawler, Dataset } from 'crawlee';
import { firefox } from 'playwright';

// ----------------- Constants -----------------

const BASE_URL = 'https://www.rozee.pk';
const JOBS_PER_PAGE = 20;

// ----------------- Helpers -----------------

const cleanText = (text) => {
    if (!text) return '';
    return text.replace(/\s+/g, ' ').replace(/\u00A0/g, ' ').trim();
};

const parseNumber = (value, fallback) => {
    const num = Number(value);
    return Number.isFinite(num) && num > 0 ? num : fallback;
};

const htmlToText = (html) => {
    if (!html) return '';
    return cleanText(
        html
            .replace(/<\s*br\s*\/?>/gi, '\n')
            .replace(/<\/\s*(p|div|li|h[1-6])\s*>/gi, '\n')
            .replace(/<[^>]+>/g, ' ')
            .replace(/\n\s*\n+/g, '\n\n')
    );
};

const normalizeLocation = (loc) => {
    if (!loc) return '';
    const parts = loc
        .split(',')
        .map((p) => cleanText(p))
        .filter((p) => p && !p.includes('[object') && !/^\d+$/.test(p));
    return [...new Set(parts.map((p) => p.toLowerCase()))].map(
        (l) => parts.find((p) => p.toLowerCase() === l)
    ).slice(0, 3).join(', ');
};

/**
 * Parse job data from window.apResp format
 */
const parseJobFromApResp = (job) => {
    const jobId = job.jid || job.id || '';
    const permaLink = job.permaLink || '';
    const url = permaLink ? `${BASE_URL}/${permaLink}` : `${BASE_URL}/job/view/${jobId}`;

    let salary = '';
    if (job.salaryNHide_exact || job.salaryTHide_exact) {
        const min = job.salaryNHide_exact;
        const max = job.salaryTHide_exact;
        if (min && max && min !== max) {
            salary = `PKR ${min.toLocaleString()} - ${max.toLocaleString()}`;
        } else if (min || max) {
            salary = `PKR ${(min || max).toLocaleString()}`;
        }
    } else if (job.salary) {
        salary = cleanText(job.salary);
    }

    return {
        source: 'rozee.pk',
        job_id: String(jobId),
        url,
        title: cleanText(job.title || ''),
        company: cleanText(job.company || ''),
        location: normalizeLocation(job.city || job.location || ''),
        salary,
        contract_type: cleanText(job.jobType || job.employment_type || ''),
        experience: cleanText(job.experience_text || job.experience || ''),
        skills: Array.isArray(job.skills) ? job.skills : [],
        description_html: job.description || job.description_raw || null,
        description_text: htmlToText(job.description || job.description_raw || ''),
        date_posted: job.created || job.datePosted || null,
        scraped_at: new Date().toISOString(),
    };
};

/**
 * Build search URL with pagination
 */
const buildSearchUrl = (keyword, offset = 0) => {
    const kw = keyword?.trim() || 'all';
    const encodedKw = encodeURIComponent(kw);
    if (offset === 0) {
        return `${BASE_URL}/job/jsearch/q/${encodedKw}`;
    }
    return `${BASE_URL}/job/jsearch/q/${encodedKw}/fpn/${offset}`;
};

// ----------------- MAIN -----------------

await Actor.init();

const input = (await Actor.getInput()) || {};
const {
    keyword = '',
    location: locationFilter = '',
    results_wanted: RESULTS_WANTED_RAW = 20,
    max_pages: MAX_PAGES_RAW = 10,
    proxyConfiguration,
} = input;

const RESULTS_WANTED = parseNumber(RESULTS_WANTED_RAW, 20);
const MAX_PAGES = parseNumber(MAX_PAGES_RAW, 10);

log.info(`🚀 RozeePk Scraper | target=${RESULTS_WANTED}, keyword="${keyword || 'all'}", location="${locationFilter || 'all'}"`);

// Setup proxy configuration
const proxyConfig = await Actor.createProxyConfiguration(proxyConfiguration);

// Build list of URLs to crawl
const startUrls = [];
for (let i = 0; i < MAX_PAGES; i++) {
    startUrls.push({ url: buildSearchUrl(keyword, i * JOBS_PER_PAGE) });
}

// State for collecting jobs
const allJobs = [];
const seenJobIds = new Set();

const crawler = new PlaywrightCrawler({
    launchContext: {
        launcher: firefox,
        launchOptions: {
            headless: true,
        },
    },
    proxyConfiguration: proxyConfig,
    maxConcurrency: 1, // One at a time to maintain order
    maxRequestRetries: 2,
    navigationTimeoutSecs: 90,
    requestHandlerTimeoutSecs: 120,

    // Block heavy resources
    preNavigationHooks: [
        async ({ page }) => {
            await page.route('**/*', (route) => {
                const type = route.request().resourceType();
                const url = route.request().url();

                if (['image', 'font', 'media'].includes(type) ||
                    url.includes('google-analytics') ||
                    url.includes('googletagmanager') ||
                    url.includes('facebook') ||
                    url.includes('doubleclick')) {
                    return route.abort();
                }
                return route.continue();
            });
        },
    ],

    requestHandler: async ({ page, request }) => {
        // Check if we already have enough jobs
        if (allJobs.length >= RESULTS_WANTED) {
            log.info('✅ Already collected enough jobs, skipping remaining pages');
            return;
        }

        log.info(`📄 Processing: ${request.url}`);

        // Wait for window.apResp to populate
        try {
            await page.waitForFunction(
                () => window.apResp && window.apResp.jobs && window.apResp.jobs.basic && window.apResp.jobs.basic.length > 0,
                { timeout: 45000 }
            );
        } catch {
            // Try scrolling to trigger lazy load
            log.info('🔄 Scrolling to trigger data load...');
            await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
            await page.waitForTimeout(3000);

            const hasData = await page.evaluate(() =>
                window.apResp && window.apResp.jobs && window.apResp.jobs.basic && window.apResp.jobs.basic.length > 0
            );

            if (!hasData) {
                log.warning(`No job data found on: ${request.url}`);
                return;
            }
        }

        // Extract jobs from window.apResp
        const jobData = await page.evaluate(() => {
            const apResp = window.apResp;
            if (!apResp || !apResp.jobs || !apResp.jobs.basic) {
                return { jobs: [], total: 0 };
            }
            return {
                jobs: apResp.jobs.basic,
                total: apResp.numFound || apResp.jobs.basic.length
            };
        });

        log.info(`📊 Found ${jobData.jobs.length} jobs on page (total available: ${jobData.total})`);

        // Parse and filter jobs
        let addedCount = 0;
        for (const job of jobData.jobs) {
            if (allJobs.length >= RESULTS_WANTED) break;

            const jobId = String(job.jid || job.id);
            if (seenJobIds.has(jobId)) continue;

            // Apply location filter if specified
            if (locationFilter?.trim()) {
                const jobLocation = (job.city || job.location || '').toLowerCase();
                if (!jobLocation.includes(locationFilter.toLowerCase())) {
                    continue;
                }
            }

            const parsed = parseJobFromApResp(job);
            if (parsed.title && parsed.job_id) {
                seenJobIds.add(jobId);
                allJobs.push(parsed);
                addedCount++;
            }
        }

        log.info(`✅ Added ${addedCount} jobs (total: ${allJobs.length}/${RESULTS_WANTED})`);
    },

    failedRequestHandler: async ({ request }, error) => {
        log.error(`Failed: ${request.url}`, { error: error.message });
    },
});

await crawler.run(startUrls);

// Save results
if (allJobs.length === 0) {
    log.error('❌ No jobs scraped');
} else {
    log.info(`💾 Saving ${allJobs.length} jobs to dataset...`);
    await Dataset.pushData(allJobs);
    log.info(`🎉 Successfully scraped ${allJobs.length} jobs from Rozee.pk`);
}

await Actor.exit();
