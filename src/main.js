import { Actor, log } from 'apify';
import { Dataset } from 'crawlee';
import { firefox } from 'playwright';

// ----------------- Constants -----------------

const BASE_URL = 'https://www.rozee.pk';
const JOBS_PER_PAGE = 20;

const USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:147.0) Gecko/20100101 Firefox/147.0',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 15.7; rv:147.0) Gecko/20100101 Firefox/147.0',
    'Mozilla/5.0 (X11; Linux x86_64; rv:147.0) Gecko/20100101 Firefox/147.0',
];

const getRandomUserAgent = () => USER_AGENTS[Math.floor(Math.random() * USER_AGENTS.length)];
const randomDelay = (min = 500, max = 1500) => new Promise((r) => setTimeout(r, Math.floor(Math.random() * (max - min)) + min));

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

    // Handle salary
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
        valid_through: job.validThrough || job.expiry || null,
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

    // Setup proxy - residential required for this site
    const proxyConfig = await Actor.createProxyConfiguration(proxyConfiguration);

    log.info(`🚀 RozeePk Scraper | target=${RESULTS_WANTED}, keyword="${keyword || 'all'}", location="${locationFilter || 'all'}"`);

    let browser;
    try {
        // ===== STEP 1: Launch Firefox browser with proxy =====
        log.info('🦊 Launching Firefox browser...');

        // Get proxy URL for Firefox
        let proxyServer = null;
        if (proxyConfig) {
            const proxyUrl = await proxyConfig.newUrl();
            if (proxyUrl) {
                // Parse proxy URL for Firefox format
                const url = new URL(proxyUrl);
                proxyServer = `${url.protocol}//${url.host}`;
                log.info(`🌐 Using proxy: ${proxyServer.substring(0, 30)}...`);
            }
        }

        browser = await firefox.launch({
            headless: true,
            proxy: proxyServer ? { server: proxyServer } : undefined,
        });

        const context = await browser.newContext({
            userAgent: getRandomUserAgent(),
            viewport: { width: 1366, height: 768 },
            ignoreHTTPSErrors: true,
            extraHTTPHeaders: {
                'Accept-Language': 'en-US,en;q=0.9',
            },
        });

        const page = await context.newPage();

        // Block heavy resources for speed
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

        // ===== STEP 2: Navigate and extract jobs from window.apResp =====
        const allJobs = [];
        const seenJobIds = new Set();
        let offset = 0;
        let pageNum = 1;

        while (allJobs.length < RESULTS_WANTED && pageNum <= MAX_PAGES) {
            const searchUrl = buildSearchUrl(keyword, offset);
            log.info(`📄 Loading page ${pageNum}: ${searchUrl}`);

            try {
                await page.goto(searchUrl, {
                    waitUntil: 'load',
                    timeout: 90000
                });

                // Wait for window.apResp to populate with increased timeout
                log.info('⏳ Waiting for job data to load...');
                try {
                    await page.waitForFunction(
                        () => window.apResp && window.apResp.jobs && window.apResp.jobs.basic && window.apResp.jobs.basic.length > 0,
                        { timeout: 45000 }
                    );
                } catch (waitErr) {
                    // Try scrolling to trigger lazy load
                    log.info('🔄 Scrolling to trigger data load...');
                    await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
                    await page.waitForTimeout(3000);

                    // Check again
                    const hasData = await page.evaluate(() =>
                        window.apResp && window.apResp.jobs && window.apResp.jobs.basic && window.apResp.jobs.basic.length > 0
                    );

                    if (!hasData) {
                        log.warning(`Page ${pageNum}: No job data after scroll`);
                        offset += JOBS_PER_PAGE;
                        pageNum++;
                        continue;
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

                if (pageNum === 1) {
                    log.info(`📊 Total jobs available: ${jobData.total}`);
                }

                if (!jobData.jobs || jobData.jobs.length === 0) {
                    log.info('📭 No more jobs found on this page');
                    break;
                }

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

                log.info(`✅ Page ${pageNum}: +${addedCount} jobs (total: ${allJobs.length}/${RESULTS_WANTED})`);

                // Check if we've collected enough
                if (allJobs.length >= RESULTS_WANTED) {
                    break;
                }

                // Move to next page
                offset += JOBS_PER_PAGE;
                pageNum++;

                // Delay between pages
                await randomDelay(1000, 2000);

            } catch (err) {
                log.warning(`Page ${pageNum} error: ${err.message}`);
                // Try to continue with next page
                offset += JOBS_PER_PAGE;
                pageNum++;
                if (pageNum > MAX_PAGES) break;
            }
        }

        await browser.close();

        // ===== STEP 3: Save results =====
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
