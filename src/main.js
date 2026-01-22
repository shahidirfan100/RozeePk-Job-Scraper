import { Actor, log } from 'apify';
import { Dataset } from 'crawlee';
import { chromium } from 'playwright';

// ------Constants -----------------

const BASE_URL = 'https://www.rozee.pk';
const SEARCH_API_URL = `${BASE_URL}/services/job/jobSearch`;
const JOBS_PER_PAGE = 20;

const USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0',
];

const getRandomUserAgent = () => USER_AGENTS[Math.floor(Math.random() * USER_AGENTS.length)];
const randomDelay = (min = 50, max = 150) => new Promise((r) => setTimeout(r, Math.floor(Math.random() * (max - min)) + min));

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
    const unique = [...new Set(parts.map((p) => p.toLowerCase()))].map(
        (l) => parts.find((p) => p.toLowerCase() === l)
    );
    return unique.slice(0, 3).join(', ');
};

/**
 * Parse job data from API response
 */
const parseJobFromApi = (job) => {
    const jobId = job.jid || job.id || '';
    const permaLink = job.permaLink || '';
    const url = permaLink ? `${BASE_URL}/${permaLink}` : `${BASE_URL}/job/view/${jobId}`;

    return {
        source: 'rozee.pk',
        job_id: String(jobId),
        url,
        title: cleanText(job.title || ''),
        company: cleanText(job.company || ''),
        location: normalizeLocation(job.city || job.location || ''),
        salary: cleanText(job.salary || job.salaryText || ''),
        contract_type: cleanText(job.jobType || job.employment_type || ''),
        experience: cleanText(job.experience_text || job.experience || ''),
        skills: Array.isArray(job.skills) ? job.skills : [],
        description_html: job.description || null,
        description_text: htmlToText(job.description || ''),
        date_posted: job.created || job.datePosted || null,
        valid_through: job.validThrough || job.expiry || null,
        scraped_at: new Date().toISOString(),
    };
};

// ----------------- MAIN -----------------

Actor.main(async () => {
    log.setLevel(log.LEVELS.INFO);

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

    const proxyConfig = await Actor.createProxyConfiguration(proxyConfiguration);
    const proxyUrl = proxyConfig ? await proxyConfig.newUrl() : null;

    log.info(`🚀 RozeePk API Scraper | target=${RESULTS_WANTED}, keyword="${keyword || 'all'}", location="${locationFilter || 'all'}"`);

    let browser;
    try {
        // ===== STEP 1: Launch stealth browser =====
        log.info('🌐 Launching stealth browser...');

        browser = await chromium.launch({
            headless: true,
            args: [
                '--no-sandbox',
                '--disable-dev-shm-usage',
                '--disable-blink-features=AutomationControlled',
                '--disable-features=IsolateOrigins,site-per-process',
                '--disable-web-security',
                '--no-first-run',
                '--disable-extensions',
            ],
        });

        const context = await browser.newContext({
            userAgent: getRandomUserAgent(),
            viewport: { width: 1366, height: 768 },
            proxy: proxyUrl ? { server: proxyUrl } : undefined,
            bypassCSP: true,
            ignoreHTTPSErrors: true,
            extraHTTPHeaders: {
                'Accept-Language': 'en-US,en;q=0.9',
            },
        });

        // Remove webdriver detection
        await context.addInitScript(() => {
            Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
            Object.defineProperty(navigator, 'plugins', { get: () => [1, 2, 3, 4, 5] });
            Object.defineProperty(navigator, 'languages', { get: () => ['en-US', 'en'] });
            window.chrome = { runtime: {} };
        });

        const page = await context.newPage();

        // Block heavy resources for speed (keep stylesheets for page load)
        await page.route('**/*', (route) => {
            const type = route.request().resourceType();
            if (['image', 'media', 'font'].includes(type)) {
                return route.abort();
            }
            return route.continue();
        });

        // ===== STEP 2: Load page and extract token =====
        const searchKw = keyword?.trim() || 'all';
        let rzTkn = '';

        // Try to load search page first, fall back to homepage if it fails
        const urlsToTry = [
            `${BASE_URL}/job/jsearch/q/${encodeURIComponent(searchKw)}/fc/1`,
            `${BASE_URL}/`,
        ];

        for (let i = 0; i < urlsToTry.length; i++) {
            const url = urlsToTry[i];
            try {
                log.info(`📄 Loading: ${url}`);
                await page.goto(url, {
                    waitUntil: 'domcontentloaded',
                    timeout: 90000
                });
                await page.waitForTimeout(3000);

                // Extract rzTkn token from page using page.content() to avoid null errors
                const pageContent = await page.content();
                const match = pageContent.match(/rzTkn\s*[:=]\s*['"]([^'"]+)['"]/);
                rzTkn = match ? match[1] : '';

                if (rzTkn) {
                    log.info(`🔑 Extracted rzTkn token: ${rzTkn.substring(0, 10)}...`);
                    break;
                } else {
                    log.warning(`⚠️ No token found on ${url}`);
                }
            } catch (err) {
                log.warning(`Failed to load ${url}: ${err.message}`);
            }
        }

        // Token is required - exit if not found
        if (!rzTkn) {
            log.error('❌ Could not extract rzTkn token from any page. Cannot proceed.');
            await browser.close();
            return;
        }

        // ===== STEP 3: Fetch jobs via API =====
        const allJobs = [];
        let offset = 0;
        let totalFound = 0;
        let pageNum = 1;

        while (allJobs.length < RESULTS_WANTED && pageNum <= MAX_PAGES) {
            log.info(`📡 Fetching page ${pageNum} (offset: ${offset})...`);

            try {
                // Build form data
                const formData = new URLSearchParams();
                formData.append('jobType', 'Default');
                formData.append('filters[q]', searchKw);
                formData.append('filters[fpn]', String(offset));
                formData.append('rzTkn', rzTkn);
                formData.append('uid', '');

                // Add location filter if provided
                if (locationFilter?.trim()) {
                    formData.append('filters[fcn]', locationFilter.trim());
                }

                // Make API call from browser context for stealth
                const response = await page.evaluate(async (params) => {
                    const { apiUrl, body } = params;
                    try {
                        const res = await fetch(apiUrl, {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
                                'X-Requested-With': 'XMLHttpRequest',
                                'Accept': '*/*',
                            },
                            body: body,
                            credentials: 'include',
                        });
                        return await res.json();
                    } catch (e) {
                        return { error: e.message };
                    }
                }, { apiUrl: SEARCH_API_URL, body: formData.toString() });

                if (response.error) {
                    log.warning(`API error: ${response.error}`);
                    break;
                }

                // Parse response
                const jobs = response?.response?.jobs?.basic || [];
                totalFound = response?.response?.numFound || 0;

                if (pageNum === 1) {
                    log.info(`📊 Total jobs found: ${totalFound}`);
                }

                if (jobs.length === 0) {
                    log.info('📭 No more jobs found');
                    break;
                }

                // Parse and add jobs
                for (const job of jobs) {
                    if (allJobs.length >= RESULTS_WANTED) break;

                    const parsed = parseJobFromApi(job);
                    if (parsed.title && parsed.job_id) {
                        allJobs.push(parsed);
                    }
                }

                log.info(`✅ Page ${pageNum}: +${jobs.length} jobs (total: ${allJobs.length}/${RESULTS_WANTED})`);

                // Check if we've reached the end
                if (offset + JOBS_PER_PAGE >= totalFound) {
                    log.info('📄 Reached end of results');
                    break;
                }

                offset += JOBS_PER_PAGE;
                pageNum++;

                // Small delay between requests
                await randomDelay(100, 300);
            } catch (err) {
                log.warning(`Page ${pageNum} error: ${err.message}`);
                break;
            }
        }

        await browser.close();

        // ===== STEP 4: Save results =====
        if (allJobs.length === 0) {
            log.error('❌ No jobs scraped');
            return;
        }

        log.info(`💾 Saving ${allJobs.length} jobs to dataset...`);
        await Dataset.pushData(allJobs);

        log.info(`🎉 Successfully scraped ${allJobs.length} jobs from Rozee.pk`);

    } catch (err) {
        log.error(`Fatal error: ${err.message}`);
        if (browser) await browser.close().catch(() => { });
        throw err;
    }
});
