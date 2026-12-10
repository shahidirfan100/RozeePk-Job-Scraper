# API Discovery: Rozee.pk

Last verified: 2026-12-10

## Target

Rozee.pk keyword search at `https://www.rozee.pk`. The Actor collects public job listings without a Rozee account, cookie, or API key. Every request passes through Cloudflare, which decides per egress address whether to answer, challenge, or tarpit.

State on 2026-12-10: the contract below is correct and unchanged. Addresses are the variable. Around 07:35 UTC every Apify pool (global residential, residential PK, residential US, datacenter) answered the Cloudflare JS challenge, and a real Chromium through residential PK could not open the page at all. At 07:41 UTC the same build succeeded: residential PK timed out, residential US returned `403`, and datacenter returned `200` with 20 jobs (run `ij3YdPHIbEH2uBe9t`). A local burst of about ten requests in two minutes at 07:18 UTC put the home address behind the challenge until about 07:40 UTC, roughly 20 minutes. The Actor therefore rotates route on a challenge and reports the routes it tried instead of retrying one address.

## Selected API (primary)

- Endpoint: `https://www.rozee.pk/services/job/jobSearch`
- Method: `POST`
- Auth: none
- Cookies: none required
- Response: JSON
- Pagination: `filters[fpn]` offset in steps of 20

The endpoint returns every documented normalized field source in one 20-job response, including `description_raw`, salary fields, `latlng`, and `applyBy`. That is why it beats the HTML search page as a source.

## Request contract (method, URL, params, headers, auth)

Body, `application/x-www-form-urlencoded; charset=UTF-8`:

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

Impit generates the TLS fingerprint and the browser headers. The Actor does not set `user-agent`, `sec-ch-ua*`, or `sec-fetch-*` itself.

Client: impit `0.14.10`, `browser: 'chrome'`, one instance reused across pages of the same route. The package's `Browser` type lists `chrome`, 15 versioned Chrome profiles (`chrome100` to `chrome157`), `firefox`, 6 versioned Firefox profiles (`firefox128` to `firefox158`), `okhttp`, `okhttp3`/`4`/`5`, and `ios18`. The Actor asks only for `chrome`; versioned profiles add no benefit (see the matrix).

Proxy route order:

1. Custom `proxyConfiguration.proxyUrls`, when supplied.
2. The Apify Proxy group or country the input asks for, when supplied.
3. Apify Residential Pakistan.
4. Apify Residential United States.
5. Apify datacenter proxy.

Each attempt opens a new proxy session, so a challenged address is not reused. `useApifyProxy: false` in the input means a direct connection, on the platform too.

### Response to a challenge

A rejected request is a Cloudflare JS challenge page ("Just a moment...", `cf_chl` in the body), served with `403`. The same challenge page answers `GET /job/jsearch/q/<keyword>`, so a browser bootstrap would need to solve it too; headless Chromium did not (see the matrix). After the challenge window, some requests turn into 30 s timeouts instead of `403`. Both are treated the same way: the address is burned, rotate.

A block is usually pool-wide for a while. On 2026-12-10 at 08:04 every route refused the request and the same input succeeded on the first try at 08:09, so a single pass over the routes is not enough. Recovery runs `CHALLENGE_CYCLES = 3` passes, one attempt per route each, with a 60 s pause between passes and 2 s between routes. Worst case is nine requests and about three minutes, after which the run reports the last `cf-ray` instead of hanging. Each attempt opens a new proxy session, so a route is retried on a different address rather than the same one.

### Live request matrix

| Date       | Route                                     | Profile      | Headers                   | Status | Result                                                                                                                      |
| ---------- | ----------------------------------------- | ------------ | ------------------------- | -----: | --------------------------------------------------------------------------------------------------------------------------- |
| 2026-12-10 | Direct                                    | `chrome`     | Impit only                |    200 | JSON, 20 jobs, 0.5 s                                                                                                        |
| 2026-12-10 | Direct                                    | `chrome`     | Impit plus target headers |    200 | JSON, 20 jobs, 0.5 s (same client, 2 posts)                                                                                 |
| 2026-12-10 | Direct                                    | `chrome`     | Impit plus target headers |    403 | Challenge after ~10 requests in ~2 min                                                                                      |
| 2026-12-10 | Direct                                    | `firefox`    | Impit plus target headers |    429 | Tested inside a challenged window; inconclusive                                                                             |
| 2026-12-10 | Direct                                    | `chrome`     | Impit plus target headers |    200 | Recovered after the window closed                                                                                           |
| 2026-12-10 | Headless Chromium 159                     | n/a          | Real browser              |    403 | Still "Just a moment..." after 28 s; no `cf_clearance`                                                                      |
| 2026-11-25 | Apify Residential PK                      | `chrome`     | Impit plus target headers |    200 | Production winner, run `dsTg0BDex1G73HeMZ`                                                                                  |
| 2026-11-25 | Apify Residential PK                      | `chrome`     | Impit plus target headers |    403 | Run `GpedsnWn3FjxMsuE2`, two addresses                                                                                      |
| 2026-11-25 | Apify Residential US                      | `chrome`     | Impit plus target headers |    200 | Same run, recovered on the third address                                                                                    |
| 2026-12-10 | Apify Residential PK                      | `chrome`     | Impit plus target headers |    403 | Run `vJ5nQQpf4oleoqled`                                                                                                     |
| 2026-12-10 | Apify Residential US                      | `chrome`     | Impit plus target headers |    403 | Same run                                                                                                                    |
| 2026-12-10 | Apify datacenter                          | `chrome`     | Impit plus target headers |    403 | Same run                                                                                                                    |
| 2026-12-10 | Apify global residential                  | `chrome`     | Impit plus target headers |    403 | Unpinned pool, same window                                                                                                  |
| 2026-12-10 | Apify datacenter                          | `chrome`     | Impit plus target headers |    200 | Run `ij3YdPHIbEH2uBe9t`: PK timed out, US 403, datacenter 20 jobs                                                           |
| 2026-12-10 | Direct (home address)                     | `chrome`     | Impit plus target headers |    200 | Local run after the challenge cleared, 20 jobs in 2 s                                                                       |
| 2026-12-10 | Apify datacenter ×6                       | 6 profiles   | Impit plus target headers |    403 | 6 distinct IPs (ORD, DFW, EWR, ARN, LAX, DFW), all refused                                                                  |
| 2026-12-10 | Apify Residential PK ×6                   | 6 profiles   | Impit plus target headers |    403 | 6 distinct IPs (LHE, LHE, SIN, KHI, SIN, KHI), all refused                                                                  |
| 2026-12-10 | Direct, one address                       | `chrome157`  | Impit plus target headers |    200 | 20 jobs, 125 KB, 0.9 s                                                                                                      |
| 2026-12-10 | Direct, one address                       | `firefox158` | Impit plus target headers |    200 | 20 jobs, 125 KB, 0.5 s                                                                                                      |
| 2026-12-10 | Direct, one address                       | `okhttp5`    | Impit plus target headers |    200 | 20 jobs, 125 KB, 0.5 s                                                                                                      |
| 2026-12-10 | Direct, one address                       | `ios18`      | Impit plus target headers |    200 | 20 jobs, 125 KB, 7.0 s                                                                                                      |
| 2026-12-10 | Direct, closing control                   | `chrome`     | Impit plus target headers |    n/a | 30 s timeout: the window closed during the run                                                                              |
| 2026-12-10 | Apify PK, US, datacenter                  | `chrome`     | Impit plus target headers |    403 | Run `kURe5gAHUbsjpR66C` (build 1.0.27), all 4 attempts                                                                      |
| 2026-12-10 | Apify Residential PK                      | `chrome`     | Impit plus target headers |    200 | Run `NHqQTPQWcLh9PUAek` (build 1.0.27), first attempt, 3 s, 20 jobs                                                         |
| 2026-12-10 | Apify PK, then US, then datacenter, twice | `chrome`     | Impit plus target headers |    200 | Run `MGS66oPMChIfA0xgw` (build 1.0.28): six `403`s over two passes, 60 s apart, recovered on attempt 7; 53 jobs in 3 m 27 s |
| 2026-12-10 | Apify Residential PK                      | `chrome`     | Impit plus target headers |    200 | Run `nxEbhKZe7w7DwD1kS` (build 1.0.28), first attempt, 7 s, 20 jobs                                                         |

Winning row: Apify Residential Pakistan with `chrome` and the target headers. What the matrix proves is the address, not the profile: the same client that returns 200 in a clean window returns 403 minutes later. Only a new address recovers.

Profile comparison, 2026-12-10: `chrome`, `chrome157`, `firefox158`, `okhttp5`, and `ios18` all returned the same 20 jobs and the same 125 KB payload from one address, 75 s apart, with `chrome` controls bracketing the run. No profile changed the outcome. `ios18` was slower (7 s against 0.5 to 0.9 s), one sample only. The Actor therefore keeps `chrome`: it has the most 200s on record and no other profile earns its place.

Not tested: an app or mobile endpoint. No evidence was found that one exists, and `mobapp.rozee.pk` redirected to the main site.

## Response shape (field list + one redacted sample)

Top-level keys are `response` and `code`. The response contains:

- `response.numFound`: total matching jobs.
- `response.jobs.basic`: regular job records.
- `response.jobs.sponsored`: sponsored job records.
- `response.pageParams`: echoed search values.
- `response.pageMeta`: result counts.
- `response.facets`: facet labels and counts.

Each job record carries 84 or more raw fields. The Actor keeps them under their original names except `description` and `description_raw`, which feed the normalized description fields.

Redacted excerpt from the live 2026-11-25 capture, shape unchanged in the 2026-12-10 responses:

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

The full redacted capture is `storage/api-sample-2026-11-25.json`. Raw probe output from 2026-12-10 is in `storage/probe-*.log`, `storage/probe-403-body.html`, and `storage/local-rebuild-2026-12-10.log`. Local `storage/` is scratch and can be purged.

## Pagination

- `filters[fpn]` accepts `0`, `20`, `40`, and later offsets.
- `basic` and `sponsored` are merged and deduplicated by `jid`.
- The loop stops at `results_wanted`, at `offset >= numFound`, when a page holds no new jobs, or at the 1,000-result cap.
- Each page is pushed to the dataset as it arrives; nothing is buffered to the end.
- `location` filters the mapped records after the response. It does not use undocumented city IDs.

Pacing: 20 s between pages. No multi-page run has been measured, so the value is a conservative guard rather than a proven optimum. The one measured data point is a local burst of about ten requests in two minutes on 2026-12-10, which triggered the challenge. The default 20-job search is a single request, so pacing never applies to it.

## Field mapping -> dataset fields

| Dataset field      | Source or derivation                                                                                 |
| ------------------ | ---------------------------------------------------------------------------------------------------- |
| `job_id`           | `jid`, then `id`                                                                                     |
| `url`              | `permaLink`, then `rozeePermaLink`; fallback `/job/view/{job_id}`                                    |
| `title`            | `title`, then `title_exact`                                                                          |
| `company`          | `company`, then `company_name`, then `company_exact`                                                 |
| `company_url`      | `companyLink` prefixed with the site origin                                                          |
| `company_logo`     | `company_image`                                                                                      |
| `location`         | Normalized combination of `city` or `city_exact` with `location`                                     |
| `city`             | `city`, then `city_exact`                                                                            |
| `country`          | `country`                                                                                            |
| `latitude`         | First `latlng` value, latitude component                                                             |
| `longitude`        | First `latlng` value, longitude component                                                            |
| `salary`           | `salary`, or a formatted range from numeric salary fields                                            |
| `salary_min`       | Positive `salaryNHide_exact`                                                                         |
| `salary_max`       | Positive `salaryTHide_exact`                                                                         |
| `salary_currency`  | `currency_unit`, default `PKR`                                                                       |
| `contract_type`    | `type`, then `type_exact`, then `jobType`                                                            |
| `experience`       | `experience_text`, then `experience`, then `max_experience_text`                                     |
| `skills`           | `skills`, then `skills_exact`, then `skill_exact`; arrays or comma-separated strings become an array |
| `description_html` | `description_raw`, then `description`                                                                |
| `description_text` | HTML-to-text conversion of the same description source                                               |
| `date_posted`      | `created`, then `displayDate`, then `created_at`                                                     |
| `apply_by`         | `applyBy`                                                                                            |
| `is_sponsored`     | `sponsored === true` or `sponsored === 'true'`                                                       |
| `job_source`       | `jobSource`                                                                                          |
| `scraped_at`       | Run timestamp in ISO 8601 format                                                                     |

Raw job fields are sanitized and retained under their original names. Empty strings, arrays, objects, `null`, and `undefined` are omitted.

## Rejected candidates (and why)

| Candidate                              | Result                                                               | Decision                    |
| -------------------------------------- | -------------------------------------------------------------------- | --------------------------- |
| `GET /services/job/jobSearch`          | Returned JSON but ignored the keyword filter                         | Rejected for keyword search |
| `https://mobapp.rozee.pk/`             | Redirected to the main site                                          | Rejected                    |
| Unknown paths on `mobapp.rozee.pk`     | Cloudflare challenge, no verified JSON route                         | Rejected                    |
| `/job/jsearch/q/<keyword>`             | HTML search page; same challenge as the API                          | Rejected as a data source   |
| `/sitemap/jobs.xml`                    | Challenge in cloud testing                                           | Rejected                    |
| `api.rozee.pk`                         | Redirected to `www.rozee.pk`                                         | Rejected                    |
| `hiring.rozee.pk`                      | HTML without the job JSON                                            | Rejected                    |
| Browser bootstrap for `cf_clearance`   | Headless Chromium 159 stayed on the challenge for 28 s on 2026-12-10 | Rejected as a fallback      |
| Longer waits on the challenged address | Still 403 after 4 minutes at one request per minute (2026-12-10)     | Replaced by route rotation  |

No silent fallback to any of these paths exists in the Actor.

## Failure protocol

1. Read this file first. Compare the failing request with the contract: URL, body, offset, headers, route.
2. Reproduce one request in isolation and save the status, `cf-ray`, and the first 1 KB of the body. Do not re-run the whole Actor to debug one call.
3. Classify it: challenge or tarpit (rotate route), rate limit (rotate route), 5xx (short backoff), contract drift (fix the contract), parse break (fix the parser).
4. Fix the shared request or parse path once.
5. Append the symptom, cause, fix, and the check that now catches it to the log below.

## Failure log (append-only: date, symptom, cause, fix)

| Date       | Run / probe                                       | Symptom                                                                                                                 | Cause                                                                                                  | Fix and catching check                                                                                    |
| ---------- | ------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------- |
| 2026-10-29 | `YWsXNcaWDANJMHENN`                               | 403 on the first page, 2 attempts                                                                                       | Cloud egress challenged                                                                                | Route escalation and backoff added                                                                        |
| 2026-11-12 | `RaIzF0mGWJC3cMM75`                               | 403 on datacenter, residential PK and US; `Proxy rejected the CONNECT tunnel with status code 590`                      | Datacenter-first routing and a proxy connection failure                                                | Residential Pakistan moved first                                                                          |
| 2026-11-12 | `AUsatTpzFubmBCei1`                               | Python build 403 everywhere, no Chromium binary                                                                         | Blocked egress plus an unusable browser runtime                                                        | Python build dropped                                                                                      |
| 2026-11-12 | `cOL6J8hfnsnflcf5A`                               | Four 403s, recovered on attempt 5 after 395 s                                                                           | Request burst kept the egress blocked                                                                  | 20 s page spacing added                                                                                   |
| 2026-11-12 | `wfaq6xqcDM1bOyxeg`                               | Challenge on all five attempts across three routes in 166 s                                                             | Every attempted address was flagged                                                                    | No code fix possible; the challenge outlasts a run                                                        |
| 2026-11-25 | `dsTg0BDex1G73HeMZ`                               | None; 20 unique jobs in 11.1 s                                                                                          | Healthy residential Pakistan route                                                                     | Build verified on Apify Cloud                                                                             |
| 2026-11-25 | `GpedsnWn3FjxMsuE2`                               | Three 403s, recovered on attempt 4 in 122 s                                                                             | First three addresses were flagged                                                                     | Bounded route escalation recovered                                                                        |
| 2026-12-10 | local run, `storage/local-rebuild-2026-12-10.log` | Four 403s, recovered on attempt 5 after 68 s                                                                            | The IP was inside a challenge window created by earlier probes                                         | Recovery loop rewritten to rotate route on a challenge instead of waiting on the burned address           |
| 2026-12-10 | profile audit                                     | The ladder asked impit for `chrome136`, `firefox144`, `okhttp5`, `ios18`                                                | `okhttp5` and `ios18` only exist from impit 0.14.10; the versioned Chrome and Firefox names were valid | Ladder removed; one `chrome` client per route, because a challenge follows the address, not the profile   |
| 2026-12-10 | headless Chromium probe                           | Challenge page after 28 s, no `cf_clearance`, API still 403 with the browser cookies                                    | Headless detection, so a browser bootstrap does not solve it                                           | Browser bootstrap rejected; no browser dependency added                                                   |
| 2026-12-10 | recovery-window probe                             | 403 for five consecutive minutes at one request per minute, then a 30 s timeout                                         | The block follows the address and outlasts any in-run wait                                             | Waits on the same address removed; only route rotation and one final 20 s wait remain                     |
| 2026-12-10 | `apify push`                                      | `dockerfile` and `readme` paths in `.actor/actor.json` resolved inside `.actor/`                                        | Paths are relative to `.actor/`, root files need `../`                                                 | Both paths changed to `../`; the push and the build now resolve                                           |
| 2026-12-10 | `vJ5nQQpf4oleoqled`, build `1.0.25`               | 403 on residential PK, residential US, datacenter, then residential PK again in 27 s                                    | Every Apify egress address in the challenge window                                                     | Route rotation kept; the run now reports the challenge instead of spending 166 s on it                    |
| 2026-12-10 | proxy probe, requested country `GB`               | `Proxy authentication required` on the requested route                                                                  | The account's residential entitlements are limited to PK and US                                        | Requested route still fails over to the default tiers; no code change                                     |
| 2026-12-10 | `apify/playwright-scraper` run                    | `net::ERR_CONNECTION_CLOSED` then a 60 s timeout on residential PK                                                      | Chromium could not reach the site through that route at all                                            | Real-browser extraction rejected; no browser dependency added                                             |
| 2026-12-10 | global residential probe                          | 403 on the unpinned residential pool, PK, US, and datacenter                                                            | The challenge covered every available egress pool                                                      | No extra tier added; the existing plan already covers the pools the account owns                          |
| 2026-12-10 | `ij3YdPHIbEH2uBe9t`, build `1.0.26`               | PK timed out at 30 s, US returned 403, datacenter returned 200; 47 s total                                              | Only the datacenter address was clean at that minute                                                   | Route rotation recovered with no manual retry; 20 unique jobs in dataset `RNpfiUADfbxBpuxBt`              |
| 2026-12-10 | local run after the window closed                 | 20 jobs in 2.07 s on the first attempt                                                                                  | Clean address                                                                                          | Confirms the contract and the parser; `npm test` covers the challenge path                                |
| 2026-12-10 | profile matrix, 2 pools × 6 profiles              | 24 requests across 12 distinct IPs, all `403`; the same five profiles returned `200` ten minutes later from one address | The block sits on the address and lifts on its own schedule                                            | No profile ladder; `chrome` kept, all five profiles verified equal on a clean address                     |
| 2026-12-10 | `kURe5gAHUbsjpR66C`, then `NHqQTPQWcLh9PUAek`     | Every route `403` at 08:04; the same input succeeded on residential PK first try at 08:09 (3 s)                         | The pool-level block lifted in five minutes                                                            | One deliberate retry instead of a loop; no code change                                                    |
| 2026-12-10 | run `jKUg4gcVabpqsGib3`, input `admin`, 100 jobs  | Four `403`s across PK, US and datacenter, then the run failed after 27 s                                                | The old budget was a single pass, too short for a block that lifts minutes later                       | Three passes with a 60 s pause; `npm test` asserts nine attempts for a three-route plan                   |
| 2026-12-10 | run `MGS66oPMChIfA0xgw`, build `1.0.28`           | Six `403`s over two full passes, then `200` on attempt 7; 53 of 100 jobs saved                                          | The block lifted two minutes into the run                                                              | The three-pass budget recovered the input that failed at 08:31; pages at offset 20 and 40 needed no retry |
