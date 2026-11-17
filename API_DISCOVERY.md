# API Discovery: Rozee.pk

Last verified: 2026-11-17

Read this file first when a run fails. It records the request contract, the
routes that were tested, and the checks that separate a real API change from a
blocked network path.

## Why the previous build failed

The earlier actor sent the search request straight from the Apify cloud. Rozee
sits behind Cloudflare, and that egress received a `403` with a challenge page
on every attempt:

```
WARN API retry 1/4 at offset 0: temporary response 403.
...
ERROR Rozee API failed at offset 0 after 4 attempts (status 403).
```

The same request returned `200` from a residential connection, so the endpoint
itself was healthy. The failure was the route, not the request body. The current
actor routes cloud runs through Apify Proxy and escalates to a residential
session if the default proxy is blocked.

## Selected API

- Endpoint: `https://www.rozee.pk/services/job/jobSearch`
- Method: `POST`
- Body: `application/x-www-form-urlencoded; charset=UTF-8`
- Auth: none
- Cookies: none required
- Pagination: `filters[fpn]` offset in steps of 20

Request body:

```
jobType=Default
filters[q]=<keyword>
filters[fpn]=<offset>
uid=
```

The endpoint also receives `accept`, `origin`, and `referer` headers. Impit
generates the browser headers and TLS fingerprint for the selected profile.

## Cloud route evidence

Probe run on Apify infrastructure, 2026-10-29, same body and headers:

| Route                                  | Status | Result                          |
| -------------------------------------- | -----: | ------------------------------- |
| Direct cloud egress                    |    403 | Cloudflare challenge page, 6 KB |
| Apify Proxy, datacenter                |    200 | JSON, 20 jobs                   |
| Apify Proxy, residential Pakistan      |    200 | JSON, 20 jobs                   |
| Apify Proxy, residential United States |    200 | JSON, 20 jobs                   |
| Apify Proxy, StaticUS3                 |    200 | JSON, 20 jobs                   |

The direct request also failed with `origin`, `referer`, and
`x-requested-with` added. Headers do not fix a blocked egress.

## 2026-11-12 re-test: rate blocks, not headers

Every route was re-tested because two cloud runs failed with `403` on all
routes. The block is triggered by request rate, not by headers or cookies.

| Route                                  | Bare `POST` | Warm `GET` + cookies | After a 90 s idle |
| -------------------------------------- | ----------: | -------------------: | ----------------: |
| Apify Proxy, datacenter                |         403 |                  403 |         not clean |
| Apify Proxy, residential Pakistan      |         200 |                  200 |               200 |
| Apify Proxy, residential United States |         403 |                    - |      not retested |
| Custom group `BUYPROXIES94952`         |         403 |                    - |      not retested |
| Custom group `qfCaFFuCodXxAS59E`       |         403 |                    - |      not retested |

- A browser warm-up (`GET /job/jsearch/q/<keyword>`, keep `PHPSESSID`, then
  `POST` with the cookie) made no difference on a blocked IP. The warm `GET`
  itself returned the 403 challenge.
- The same residential Pakistan route returned `403` on 3 back-to-back
  requests, then `200` after 90 seconds idle with the same body and headers.
  The route was never the problem; the rate was.
- Pacing results, residential Pakistan, 6 pages each:

    | Gap between pages | Result                                              |
    | ----------------- | --------------------------------------------------- |
    | 4 s               | 4/6, then 403 on page 5 and 6                       |
    | 20 s              | 5/5, all `200`                                      |
    | 10 s              | 0/6, but the pool was still blocked by the 4 s test |

- Conclusion: a burst of about 4 requests inside a minute starts a block that
  lasts roughly 90 seconds. The Actor therefore spaces pages 20 seconds apart,
  starts on residential Pakistan, and waits 20-45 seconds before a retry.

The datacenter pool is the least reliable route and is now the last tier.

## 2026-11-17 re-test: a block can lift within minutes

- The first direct probe from a residential ISP returned the usual `403`
  challenge (`cf-ray ...-KHI`). Three minutes later the same body returned
  `200` with 20 jobs on all five actor profiles tested (`chrome`,
  `chrome142`, `firefox144`, `okhttp5`, `ios18`). The block state belongs to
  the address and the moment, not to the profile or the body.
- Build `1.0.20` on Apify infrastructure ran first try on the first route
  (residential Pakistan) with no retries: run `EatPaZQ6umfndJQzb` saved 60
  jobs in 62 s, run `dDsVSdrhECF0O5pPM` saved 20 jobs in 5 s.

## Route reliability, 2026-11-17

Three requests per route, 20 s apart, through the actor's own proxy
configurations, one fresh session per request:

| Route             | 200 |            Avg | Exit nodes seen      |
| ----------------- | --: | -------------: | -------------------- |
| Residential PK    | 3/3 | 5,118 ms       | KHI, LHE, KHI        |
| Residential US    | 2/3 | 2,772 ms       | BOS, ORD, 403 at EWR |
| Datacenter        | 1/3 | 7,052 ms       | EWR 200, then 403    |

Residential Pakistan is the only route that stayed clean for all three
requests. Datacenter works sometimes and fails fast the rest of the time, so it
stays last. A proxy group or country chosen in the input is now tried before
these defaults; the tiers above remain the recovery order.

## The 403 is a Cloudflare managed challenge

The blocked response is a JavaScript challenge, not an IP ban:

```
status 403, cf-mitigated: challenge, server: cloudflare
<title>Just a moment...</title>
```

Two consequences:

- An HTTP client cannot solve it. Impit returns the challenge page; the only
  useful signal is the `cf-ray` header.
- A real browser does not solve it either when the address is flagged. Chrome
  (headless and headful, `playwright-core` 1.5x, 40 seconds on the search page)
  stayed on `Just a moment...`, never received `cf_clearance`, and its in-page
  `fetch` to the API also returned `403`. A browser bootstrap is therefore not
  a reliable fallback for a flagged address.

So the outcome depends on the reputation of the egress address. On a clean
address the same request returns `200` in 3-8 seconds. On a flagged one every
route returns the challenge, and no retry inside the block window helps.

The account's Unblocker units are exhausted (`PROXY_UNBLOCKER` is disabled),
which is the service intended for this case. Until that quota resets, a run
during a challenge window fails, and the only remedies are waiting for the
window to close or supplying a clean proxy through `proxyConfiguration`.

## Impit profile audit

Every profile exposed by impit `0.14.7` was tested against the live endpoint
through Apify Proxy. All 23 returned `200` with 20 jobs and the expected JSON.

| Profile      | Status | First request |
| ------------ | -----: | ------------: |
| `chrome`     |    200 |       2330 ms |
| `chrome100`  |    200 |        983 ms |
| `chrome101`  |    200 |       1027 ms |
| `chrome104`  |    200 |        882 ms |
| `chrome107`  |    200 |        777 ms |
| `chrome110`  |    200 |       2600 ms |
| `chrome116`  |    200 |        811 ms |
| `chrome124`  |    200 |       1130 ms |
| `chrome125`  |    200 |        866 ms |
| `chrome131`  |    200 |       1350 ms |
| `chrome136`  |    200 |       1613 ms |
| `chrome142`  |    200 |       2376 ms |
| `chrome151`  |    200 |       5233 ms |
| `firefox`    |    200 |       4052 ms |
| `firefox128` |    200 |       5010 ms |
| `firefox133` |    200 |       5929 ms |
| `firefox135` |    200 |       3944 ms |
| `firefox144` |    200 |       1878 ms |
| `okhttp`     |    200 |        791 ms |
| `okhttp3`    |    200 |        650 ms |
| `okhttp4`    |    200 |        899 ms |
| `okhttp5`    |    200 |       2001 ms |
| `ios18`      |    200 |       1098 ms |

The first request in each series includes connection setup, so the timings are
not a benchmark. The point is that no profile is rejected. The actor starts on
`chrome` and rotates through `chrome136`, `firefox144`, `okhttp5`, and `ios18`
only after a failed attempt.

## Pagination and response shape

Successful response:

```json
{
    "response": {
        "numFound": 121,
        "jobs": {
            "basic": ["...20 job records..."],
            "sponsored": []
        },
        "pageParams": { "q": "software engineer", "fpn": "0" },
        "pageMeta": { "numFound": 121, "sponsoredNumFound": 0 },
        "facets": ["..."]
    }
}
```

- `response.numFound` is the total for the keyword.
- `filters[fpn]` accepts `0, 20, 40, ...`.
- Offset `120` returned the final job for a 121 result search.
- `response.jobs.sponsored` is a separate array. The actor merges `basic` and
  `sponsored` and deduplicates by `jid`.
- `response.facets` includes city, experience, job type, skills, career level,
  industry, gender, and company facets. These are labels and counts, not filter
  values.
- `filters[fc]` expects a numeric city id, not a city name. `fc=1184` returned
  Karachi jobs. `fc=Lahore` returned zero jobs. The actor filters by city text
  after the response, so it does not depend on undocumented city ids.

### Result count is the site's count

The live search page embeds the same total as the API. On 2026-10-29,
`https://www.rozee.pk/job/jsearch/q/admin` embedded `numFound: 67`, and the
API returned `numFound: 67`. A run for `admin` with a target of 200 saved all
67 jobs and stopped at offset 80 because `80 >= 67`. The target was not reached
because the site has 67 matches for that exact term, not because the actor
skipped pages.

A broader term changes the count. `administration` returned `numFound: 205` in
the same probe. If a user expects more jobs, the search term is the limit to
check first.

## Candidate matrix

| Candidate                          | Result                                                       | Decision                    |
| ---------------------------------- | ------------------------------------------------------------ | --------------------------- |
| `POST /services/job/jobSearch`     | 200 JSON, 20 jobs per page, rich records                     | Selected                    |
| `GET /services/job/jobSearch`      | 200 JSON, but ignores `filters[q]` and returns all 8982 jobs | Rejected for keyword search |
| `https://mobapp.rozee.pk/`         | Redirects to the main site                                   | Rejected                    |
| Unknown paths on `mobapp.rozee.pk` | Cloudflare challenge, no verified JSON route                 | Rejected                    |
| `/job/jsearch/q/<keyword>`         | 403 challenge from cloud, HTML                               | Rejected                    |
| `/sitemap/jobs.xml`                | 403 challenge from cloud                                     | Rejected                    |
| `api.rozee.pk`                     | Redirects to `www.rozee.pk`                                  | Rejected                    |
| `hiring.rozee.pk`                  | 200 HTML, no job JSON                                        | Rejected                    |
| Patchright browser bootstrap       | Repeated 403 and auth errors                                 | Rejected                    |

The canonical JSON service already accepts mobile TLS profiles (`okhttp`,
`okhttp3`, `okhttp4`, `okhttp5`, `ios18`). A separate mobile host is not needed.

## Failure playbook

1. Read the failing run log and find the route label, attempt number, offset,
   profile, HTTP status, and `cf-ray` header.
2. If the response is `403` and the body contains `Just a moment`,
   `challenge-platform`, or `cf_clearance`, the egress is blocked by a managed
   challenge. Confirm that Apify Proxy is enabled. On Apify Cloud the actor adds
   residential Pakistan, residential United States, and the datacenter pool in
   that order. If all routes fail, the address is flagged: wait for the window
   to close or supply a clean proxy through `proxyConfiguration`. Do not add a
   browser bootstrap, because a browser also loops on the challenge.
3. If a `200` response is HTML, treat it as a challenge. The actor checks the
   body markers before parsing JSON.
4. If a `200` response is JSON without `response.jobs.basic` or
   `response.jobs.sponsored`, the response shape changed. Inspect the top-level
   keys and update `interpretResponse` and `mergeJobs` together.
5. If the response is `429` or `403`, keep the `Retry-After` handling. The
   actor makes 5 attempts across the proxy routes, waits 20-45 seconds between
   blocked attempts, and rotates the proxy session and profile. The 20 second
   floor matters: a 4 second retry kept the block alive in testing, and a 90
   second idle cleared it. The warning includes the `cf-ray` value for
   diagnosis.
6. If `response.jobs.basic` is empty and `numFound` is `0`, the search has no
   matches. That is not a failure.
7. If offset is greater than or equal to `numFound`, stop. Do not request more
   pages.
8. If page 0 fails after all attempts, the run exits with code 1. If a later
   page fails, the actor keeps the jobs already saved and ends successfully.

## Failure log

| Date       | Run                 | Cause                                                                                                                                  | Fix                                                        |
| ---------- | ------------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| 2026-10-29 | `YWsXNcaWDANJMHENN` | 403 on the first page, 2 attempts                                                                                                      | Route escalation and backoff added                         |
| 2026-11-12 | `RaIzF0mGWJC3cMM75` | 403 on datacenter, residential PK, and residential US; 8 attempts; last error `Proxy rejected the CONNECT tunnel with status code 590` | Residential Pakistan moved to the first tier; 20 s backoff |
| 2026-11-12 | `AUsatTpzFubmBCei1` | Python build: 403 everywhere plus a missing Playwright chromium binary                                                                 | Python build dropped; Node build kept                      |
| 2026-11-12 | `cOL6J8hfnsnflcf5A` | Four 403s, recovered on attempt 5 after 395 s                                                                                          | 20 s page spacing added                                    |
| 2026-11-12 | `wfaq6xqcDM1bOyxeg` | Challenge on all five attempts across three routes, 168 s                                                                              | None; the egress address was flagged. See above            |
| 2026-11-17 | local probe         | Direct probe returned the 403 challenge, then `200` on all five profiles three minutes later                                           | None; the block window expired. Build `1.0.20` then ran first try |

The last run shows the failure mode that matters for a store test: the run
either succeeds on the first request or burns minutes on 403s. Starting on the
cleanest route is cheaper than retrying the worst one.

## Reproduce the request

Local run:

```
apify run --purge
```

Cloud run:

```
apify push
apify call rozeepk-jobs-scraper
```

Minimal request with impit:

```js
import { Impit } from 'impit';

const client = new Impit({ browser: 'chrome', proxyUrl: '<proxy-url>' });
const response = await client.fetch('https://www.rozee.pk/services/job/jobSearch', {
    method: 'POST',
    headers: { 'content-type': 'application/x-www-form-urlencoded; charset=UTF-8' },
    body: new URLSearchParams({
        jobType: 'Default',
        'filters[q]': 'software engineer',
        'filters[fpn]': '0',
        uid: '',
    }).toString(),
});
console.log(response.status, await response.text());
```

## Output contract

Raw source fields are kept under their original names. The normalized fields
are:

`job_id`, `url`, `title`, `company`, `company_url`, `company_logo`, `location`,
`city`, `country`, `latitude`, `longitude`, `salary`, `salary_min`,
`salary_max`, `salary_currency`, `contract_type`, `experience`, `skills`,
`description_html`, `description_text`, `date_posted`, `apply_by`,
`is_sponsored`, `job_source`, `scraped_at`.
