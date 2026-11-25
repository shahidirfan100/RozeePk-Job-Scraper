# API Discovery: Rozee.pk

Last verified: 2026-11-25

## Target

Rozee.pk public keyword search at `https://www.rozee.pk`. The Actor collects job listings without a Rozee account, cookie, or API key.

The last fully blocked run in this account is `wfaq6xqcDM1bOyxeg`, build `1.0.18`, from 2026-11-12. It received a Cloudflare `403` challenge on all five attempts across residential Pakistan, residential United States, and datacenter routes. The endpoint and parser were not the cause of that failure.

A run history audit on 2026-11-25 covered 51 runs: 45 succeeded and 6 failed. Every failure was a proxy connection failure or a `403` challenge that outlasted the retry budget. None was a contract, pagination, or parser failure. In that snapshot, builds `1.0.16` and later recorded 20 successes and 2 failures, both `403` walls.

No current failure was reproduced on 2026-11-25:

- A direct request returned `200` JSON with 20 jobs and `numFound: 427`.
- The current Actor saved 20 mapped jobs locally.
- Apify Cloud run `KXCbzgdyDeBf6Ty4h`, build `1.0.22`, succeeded in 4.6 seconds and saved 20 jobs to dataset `2SDewHO3VJ2gDPuBN`.
- Final build `1.0.23`, run `dsTg0BDex1G73HeMZ`, succeeded in 11.1 seconds and saved 20 unique jobs to dataset `x0ennxMFcsPzyuP8u`. Eight rows without published coordinates now omit both coordinate fields instead of emitting zero.
- The omitted-keyword run `GpedsnWn3FjxMsuE2` resolved the schema default to `software engineer`. It received three 403 challenges, then recovered on attempt four in 122 seconds and saved the requested one job to dataset `LlDn9dD1v4cdwWF1E`.
- The 200-job run `RXG2UG0b3jONjl4ng` fetched ten pages in 199 seconds without a challenge.
- Three identical reruns of the baseline input on build `1.0.23` (`Zo7LhdLR4rdQhclxb`, `giuJZTeIoLJsTLpiY`, `4PqSGaP4jjXjgIoEF`) each returned 20 jobs to a non-empty dataset in 8 to 9 seconds. Build `1.0.23` therefore has 6 successes and 0 failures.
- Build `1.0.24`, run `B7xdvVQXm8kQQbOnc`, succeeded in 4 seconds and saved 20 jobs to dataset `faYFhAHj8kpcama8c`.

The remaining reliability risk is the reputation of the egress address. A Cloudflare challenge can still make a future run fail even when the request contract is unchanged.

## Selected API (primary)

- Endpoint: `https://www.rozee.pk/services/job/jobSearch`
- Method: `POST`
- Auth: none
- Cookies: none required
- Response: JSON
- Pagination: `filters[fpn]` offset in steps of 20

The endpoint returned every documented normalized field source in the captured 20-job response. `company_image` exists but was empty in all 20 records. Raw source fields are preserved, while normalized fields are added under stable dataset names.

## Request contract (method, URL, params, headers, auth)

Request body, encoded as `application/x-www-form-urlencoded; charset=UTF-8`:

```text
jobType=Default
filters[q]=<keyword>
filters[fpn]=<offset>
uid=
```

Headers sent with the request:

```text
content-type: application/x-www-form-urlencoded; charset=UTF-8
accept: application/json, text/javascript, */*; q=0.01
referer: https://www.rozee.pk/job/jsearch/q/<encoded keyword>
origin: https://www.rozee.pk
```

Impit generates the TLS and browser headers. The Actor does not manually set `user-agent`, `sec-ch-ua*`, or `sec-fetch-*`.

Proxy route order:

1. Custom `proxyConfiguration.proxyUrls`, when supplied.
2. The requested Apify Proxy group or country, when supplied.
3. Apify Residential Pakistan.
4. Apify Residential United States.
5. Apify datacenter proxy.

On Apify Cloud, the Actor adds the three default routes when proxy input is omitted or Apify Proxy is enabled. With proxy use explicitly disabled outside Apify Cloud, it uses a direct connection.

The installed client is impit `0.14.9`. One client is reused across successful pages. A recovery attempt creates a new client with a new proxy session and the next profile. The current profile ladder is `chrome`, `chrome136`, `firefox144`, `okhttp5`, and `ios18`; all are listed by the installed Impit type reference.

### Live request matrix

| Date       | Route                      | Profile  | Headers                   | Status | Jobs | Decision                                         |
| ---------- | -------------------------- | -------- | ------------------------- | -----: | ---: | ------------------------------------------------ |
| 2026-11-25 | Direct                     | `chrome` | Impit plus target headers |    200 |   20 | Local evidence                                   |
| 2026-11-25 | Apify Residential Pakistan | `chrome` | Impit plus target headers |    200 |   20 | Production winner, final run `dsTg0BDex1G73HeMZ` |

No additional profile was tested in isolation because the first production row returned the complete expected payload. The omitted-input run later exercised the Actor's real recovery sequence:

| Run                 | Attempt | Route                     | Profile     | Result                     | Decision                             |
| ------------------- | ------: | ------------------------- | ----------- | -------------------------- | ------------------------------------ |
| `GpedsnWn3FjxMsuE2` |       1 | Residential Pakistan      | `chrome`    | 403 challenge              | Retry                                |
| `GpedsnWn3FjxMsuE2` |       2 | Residential Pakistan      | `chrome136` | 403 challenge              | Switch route                         |
| `GpedsnWn3FjxMsuE2` |       3 | Residential United States | `chrome`    | 403 challenge              | Retry                                |
| `GpedsnWn3FjxMsuE2` |       4 | Residential United States | `chrome136` | 200 JSON, 20 jobs received | Recovered; saved the requested 1 job |

This sequence is recovery evidence, not a controlled profile comparison. Historical profile tests are recorded in the failure log, not presented as current evidence.

## Response shape (field list + one redacted sample)

Top-level keys are `response` and `code`. The response contains:

- `response.numFound`: total matching jobs.
- `response.jobs.basic`: regular job records.
- `response.jobs.sponsored`: sponsored job records.
- `response.pageParams`: echoed search values.
- `response.pageMeta`: result counts.
- `response.facets`: facet labels and counts.

Each job record contains 84 or more raw fields. The Actor keeps those fields under their original names except `description` and `description_raw`, which are represented by the normalized description fields.

Redacted excerpt from the live 2026-11-25 response:

```json
{
    "response": {
        "numFound": 427,
        "jobs": {
            "basic": [
                {
                    "jid": "1960320",
                    "permaLink": "software-innovation-engineer-islamabad-jobs-1960320",
                    "title": "Software Innovation Engineer",
                    "company": "Veevo Tech",
                    "companyLink": "company/naseeb-enterprise-inc",
                    "company_image": "",
                    "city": "Islamabad",
                    "country": "Pakistan",
                    "latlng": ["33.716120840000000,73.060208560000000"],
                    "salaryNHide_exact": 60000,
                    "salaryTHide_exact": 60000,
                    "currency_unit": "PKR",
                    "type": "First Shift (Day)",
                    "experience_text": "2 Years",
                    "skills": ["Product Management", "Software Development"],
                    "description_raw": "[redacted]",
                    "created": "Nov 16, 2026",
                    "applyBy": "2026-11-21T00:00:00Z",
                    "sponsored": false,
                    "jobSource": "external"
                }
            ],
            "sponsored": []
        },
        "pageParams": { "q": "software engineer", "fpn": "0", "showSalaryFacets": "no" }
    }
}
```

The full redacted capture is saved at `storage/api-sample-2026-11-25.json`. The raw capture is saved at `storage/probe-direct-2026-11-25.body`. Local storage is run output and can be purged.

## Pagination

- `filters[fpn]` accepts `0`, `20`, `40`, and subsequent offsets.
- The Actor merges `basic` and `sponsored`, then deduplicates by `jid`.
- It stops when `results_wanted` is reached, `offset >= response.numFound`, a page contains no jobs, or the existing 1,000-result safety cap is reached.
- `location` is a post-response text filter. It does not use undocumented city IDs.
- Validated records are pushed after each page, not buffered until the end.

## Field mapping -> dataset fields

| Dataset field      | Source or derivation                                                                                        |
| ------------------ | ----------------------------------------------------------------------------------------------------------- |
| `job_id`           | `jid`, then `id`                                                                                            |
| `url`              | `permaLink`, then `rozeePermaLink`; fallback `/job/view/{job_id}`                                           |
| `title`            | `title`, then `title_exact`                                                                                 |
| `company`          | `company`, then `company_name`, then `company_exact`                                                        |
| `company_url`      | `companyLink` prefixed with the site origin                                                                 |
| `company_logo`     | `company_image`                                                                                             |
| `location`         | Normalized combination of `city` or `city_exact` with `location`                                            |
| `city`             | `city`, then `city_exact`                                                                                   |
| `country`          | `country`                                                                                                   |
| `latitude`         | First `latlng` value, latitude component                                                                    |
| `longitude`        | First `latlng` value, longitude component                                                                   |
| `salary`           | `salary`, or a formatted range from numeric salary fields                                                   |
| `salary_min`       | Positive `salaryNHide_exact`                                                                                |
| `salary_max`       | Positive `salaryTHide_exact`                                                                                |
| `salary_currency`  | `currency_unit`, default `PKR`                                                                              |
| `contract_type`    | `type`, then `type_exact`, then `jobType`                                                                   |
| `experience`       | `experience_text`, then `experience`, then `max_experience_text`                                            |
| `skills`           | `skills`, then `skills_exact`, then `skill_exact`; arrays or comma-separated strings normalized to an array |
| `description_html` | `description_raw`, then `description`                                                                       |
| `description_text` | HTML-to-text conversion of the same description source                                                      |
| `date_posted`      | `created`, then `displayDate`, then `created_at`                                                            |
| `apply_by`         | `applyBy`                                                                                                   |
| `is_sponsored`     | `sponsored === true` or `sponsored === 'true'`                                                              |
| `job_source`       | `jobSource`                                                                                                 |
| `scraped_at`       | Run timestamp in ISO 8601 format                                                                            |

Raw job fields are sanitized and retained under their original names. Empty strings, empty arrays, empty objects, `null`, and `undefined` are omitted.

## Rejected candidates (and why)

These candidates were not retested on 2026-11-25 because the selected endpoint satisfied the field, pagination, and replay requirements.

| Candidate                          | Historical result                                     | Decision                    |
| ---------------------------------- | ----------------------------------------------------- | --------------------------- |
| `GET /services/job/jobSearch`      | Returned JSON but ignored the keyword filter          | Rejected for keyword search |
| `https://mobapp.rozee.pk/`         | Redirected to the main site                           | Rejected                    |
| Unknown paths on `mobapp.rozee.pk` | Cloudflare challenge, no verified JSON route          | Rejected                    |
| `/job/jsearch/q/<keyword>`         | HTML search page; cloud requests received a challenge | Rejected as a data source   |
| `/sitemap/jobs.xml`                | Cloud requests received a challenge                   | Rejected                    |
| `api.rozee.pk`                     | Redirected to `www.rozee.pk`                          | Rejected                    |
| `hiring.rozee.pk`                  | HTML without the required job JSON                    | Rejected                    |
| Browser bootstrap                  | Historical tests stayed on the Cloudflare challenge   | Rejected as a fallback      |

No silent fallback to any of these paths exists in the Actor.

## Failure log (append-only: date, symptom, cause, fix)

| Date       | Run                                      | Symptom                                                                                                                    | Cause                                                            | Fix and catching check                                                                                                                                    |
| ---------- | ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 2026-10-29 | `YWsXNcaWDANJMHENN`                      | 403 on the first page, 2 attempts                                                                                          | Cloud egress received a Cloudflare challenge                     | Route escalation and backoff added                                                                                                                        |
| 2026-11-12 | `RaIzF0mGWJC3cMM75`                      | 403 on datacenter, residential PK, and residential US; last error `Proxy rejected the CONNECT tunnel with status code 590` | Unreliable datacenter-first routing and proxy connection failure | Residential Pakistan moved first; 20 s backoff added                                                                                                      |
| 2026-11-12 | `AUsatTpzFubmBCei1`                      | Python build received 403 everywhere and lacked a Playwright Chromium binary                                               | Blocked egress plus an unusable browser runtime                  | Python build dropped; Node build kept                                                                                                                     |
| 2026-11-12 | `cOL6J8hfnsnflcf5A`                      | Four 403s, recovered on attempt 5 after 395 s                                                                              | Request burst kept the egress blocked                            | 20 s page spacing added                                                                                                                                   |
| 2026-11-12 | `wfaq6xqcDM1bOyxeg`                      | Challenge on all five attempts across three routes, 168 s                                                                  | Every attempted egress address was flagged                       | No code fix; wait for the challenge window or supply a clean proxy                                                                                        |
| 2026-11-17 | local probe                              | Direct probe returned 403, then 200 on all five Actor profiles three minutes later                                         | Temporary address-level challenge window                         | No code fix; build `1.0.20` then succeeded on the first route                                                                                             |
| 2026-11-25 | `KXCbzgdyDeBf6Ty4h`                      | No failure; 20 jobs saved in 4.6 s                                                                                         | Current endpoint and residential Pakistan route were healthy     | No runtime change for the historical 403; cloud dataset verified non-empty                                                                                |
| 2026-11-25 | self-check                               | Invalid JSON, unexpected JSON, and non-challenge HTML were retried five times                                              | Malformed responses were not marked permanent                    | Marked them permanent; `npm test` proves one request and a clean failure                                                                                  |
| 2026-11-25 | dataset check                            | Jobs without coordinates emitted zero coordinates                                                                          | Empty coordinate strings were converted with `Number('')`        | Missing values now return undefined; `npm test` covers missing and valid pairs                                                                            |
| 2026-11-25 | `dsTg0BDex1G73HeMZ`                      | Final build succeeded with 20 unique jobs in 11.1 s                                                                        | Residential Pakistan returned the documented payload             | Build `1.0.23` verified on Apify Cloud; dataset `x0ennxMFcsPzyuP8u` has no zero-coordinate rows                                                           |
| 2026-11-25 | `GpedsnWn3FjxMsuE2`                      | Three 403 challenges, then success on attempt 4 in 122 s                                                                   | The first three egress addresses were flagged                    | Existing route escalation and bounded backoff recovered; omitted keyword resolved to the schema default and saved 1 job                                   |
| 2026-11-25 | build `OjZl5vBTSJQV68JUL` (reported log) | 403 on all five attempts in 160 s                                                                                          | Every attempted egress address was flagged                       | Build id is not in this actor's build list, so the run is not attributed to `1.0.23`; current build succeeded on the same input in three consecutive runs |
| 2026-11-25 | run-history audit                        | 6 of 51 runs failed; all were proxy connection failures or `403` walls                                                     | Egress reputation, not the request contract                      | No code change; three identical reruns on build `1.0.23` each saved 20 jobs in 8 to 9 s                                                                   |

### Failure protocol

1. Compare the failing request with the contract above: URL, body, offset, headers, route, and profile.
2. Reproduce one request in isolation. Save status, safe headers, and the first 1 KB of the body. Do not re-run the whole Actor to debug one call.
3. Classify the failure as contract drift, profile rejection, rate limit, pagination change, auth expiry, parse break, or proxy connection failure.
4. Fix the shared request or parser path once. Do not patch only the call site that failed.
5. Append the symptom, cause, fix, and catching check to this log.
6. For a `403` challenge, check the route and `cf-ray`. A browser bootstrap is not a documented fallback because historical browser tests also stayed on the challenge.
