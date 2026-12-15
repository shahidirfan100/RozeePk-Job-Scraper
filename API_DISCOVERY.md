# Rozee.pk API discovery

The contract below was rebuilt from live evidence on 2026-12-10. Everything in this file is either observed in a request or a saved response, or it is marked unknown. Read this before changing any request.

## Target

- Site: `https://www.rozee.pk`, a Pakistani job board.
- Search runs server-side at `/services/job/jobSearch`.
- Cloudflare sits in front of every host, including `mobapp.rozee.pk`.
- The challenge is per egress address. A clean address gets a normal page; a flagged address gets `403` with `Just a moment...` for about 20 minutes. Verified 2026-12-10: the same URLs returned 200 through `r.jina.ai` while failing locally with `cf-ray …-KHI`.

## Selected API (primary)

- Endpoint: `https://www.rozee.pk/services/job/jobSearch`
- Method: `POST`
- Auth: none. No cookie is required on a clean address.
- Response: JSON, about 125 KB for 20 jobs.
- Pagination: `filters[fpn]` offset, step 20.

It returns every normalized field in one response, including `description_raw`, the salary numbers, `latlng`, and `applyBy`, so the HTML search page is not needed.

## Request contract

```
POST https://www.rozee.pk/services/job/jobSearch
content-type: application/x-www-form-urlencoded; charset=UTF-8
accept: application/json, text/javascript, */*; q=0.01
referer: https://www.rozee.pk/job/jsearch/q/<encoded keyword>
origin: https://www.rozee.pk

jobType=Default&filters[q]=<keyword>&filters[fpn]=<offset>&uid=
```

Client: the cleared Patchright Chrome page itself (`page.evaluate(fetch)`), so the request carries the browser TLS, HTTP/2 and cookie state. The page-set headers are `content-type` and `accept`; the body and browser cookie jar supply the rest.

## Route plan (address rotation)

The browser is opened before any page request. Routes are the addresses it may clear on, in order:

1. Custom `proxyConfiguration.proxyUrls`, when supplied.
2. The Apify Proxy group or country the input asks for, when supplied. Asking for one of the pools below moves that pool to the front.
3. Apify datacenter.
4. Apify residential United States.
5. Apify residential Pakistan.
6. Apify residential, any country.

The schema default was `{ "useApifyProxy": true }` from 2026-12-15, so the default order above applies. An explicit group/country request still moves that pool to the front. Datacenter and US go first because on 2026-12-15 residential Pakistan failed every cloud attempt (0 of 4 runs) while datacenter and US each cleared twice in 16-19 s. Each route gets 60 s; the last route gets 120 s as the one remaining alternative.

The first route that clears is kept for the whole run. Its proxy session URL is reused, because the clearance is bound to that address.

## Clearance, then browser pages

The browser runs first by design. It answers the challenge and then fetches every result page with `page.evaluate(fetch)` from the cleared page. No second HTTP client is used: on 2026-12-15 impit sent the captured clearance cookie and user agent from the same proxy URL and still got `403` on the first page, both locally and on run `dCFXuqvcYs4PyxsZ0`, while the in-page fetch returned job JSON immediately after the same clearance.

Since 2026-12-15 the browser is Patchright's persistent-context shape: `launchPersistentContext` on a fresh temp profile, `channel: 'chrome'`, `headless: false`, `viewport: null`, default user agent and headers (no override), `--no-sandbox` and `--disable-dev-shm-usage` for the container. The temp profile is deleted when the session closes.

Measured on build `1.0.44`, 2026-12-10 (HTTP path):

- Run `w2E9eOKMfBXoyXTrf`, 20 jobs: cleared via residential Pakistan in 11 s, first page in 1.7 s, run finished in 14 s.
- Run `bjIjnDDHYBD9rcJcz`, 40 jobs over two pages: cleared in 16 s, page two at the 20 s pace plus about 1 s, run finished in 41 s.

If a page comes back `403`, the clearance expired: the browser re-solves on the same route and the page is retried in the browser. If renewal fails, the loader opens a fresh session on the next route.

History: HTTP-first rotation was the previous design (`1.0.39` to `1.0.43`). Build `1.0.44` through `1.0.48` cleared in the browser then fetched with impit. On 2026-12-15 impit was removed and pages are fetched in the browser.

Evidence, 2026-12-10:

- Build `1.0.38`, pure HTTP, 8 fresh addresses across PK, US and datacenter at 17:10 local: eight `403`s, run failed. Every pool was challenged at that minute.
- Build `1.0.36`, in-browser pages only, 16:47 local: 55 of 55 jobs in 6 m 52 s.
- Build `1.0.39`, HTTP first then browser, 17:16 local: first attempt answered in 4 s, 20 of 20 jobs. 17:18 local: 40 of 40 jobs over two pages in 26 s.
- Build `1.0.41` with an unpinned residential route, 17:36 local: `403` from `GRU`, `403` from `KHI`, `403` from `ORD`, then the browser cleared through residential PK and saved 20 of 20 in 2 m 18 s. Country changed nothing; the browser attempt on the global pool failed with `chrome-error`, which is a connection problem, not a challenge.
- Build `1.0.44`, clearance then HTTP, 17:57 and 17:58 local: 14 s and 41 s for 20 and 40 jobs, against 2 m 55 s for the same 20 jobs on `1.0.41`.

## Response shape

```json
{
    "response": {
        "numFound": 427,
        "jobs": {
            "basic": [
                {
                    "jid": "1960320",
                    "title": "Software Innovation Engineer",
                    "city": "Islamabad",
                    "latlng": ["33.71612084,73.06020856"],
                    "description_raw": "[redacted]"
                }
            ],
            "sponsored": []
        },
        "pageParams": { "q": "software engineer", "fpn": "0" }
    }
}
```

Each record carries about 84 raw fields. `basic` and `sponsored` are merged and deduplicated by `jid`.

## Pagination

- `filters[fpn]` accepts 0, 20, 40 and later offsets.
- Stop at `results_wanted`, at `offset >= numFound`, when a page adds no new job, or at the 1,000 cap.
- Rows are pushed per page; nothing is buffered to the end.
- No delay between pages since 2026-12-15: pages reuse the same cleared browser page and cookie jar. Cloud run `UWOcsZ52KjknJG47P` fetched offsets 0, 20, 40 and 60 back to back in 7.4 s (71 jobs) with no challenge. The old 20 s spacer was removed after this evidence.
- The loop stops when the next offset is already past `numFound`.

Verified 2026-12-15 on cloud dataset `61h69WmzJPviOQOF1` (build `1.0.49`): 20 rows, every row has `job_id`, `title`, and a full `description_text` (average 3,596 characters), 97 keys on the first row. The run log shows one `POST /services/job/jobSearch` per page and no request to `/job/view/...` or any other detail page; `description_raw` in the search response already contains the full description.

## Field mapping -> dataset fields

| Dataset field                                           | Source                                                              |
| ------------------------------------------------------- | ------------------------------------------------------------------- |
| `job_id`                                                | `jid`                                                               |
| `url`                                                   | `permaLink` joined to the base URL, else `/job/view/<jid>`          |
| `title`                                                 | `title`, `title_exact`                                              |
| `company`, `company_url`, `company_logo`                | `company`, `companyLink`, `company_image`                           |
| `location`, `city`, `country`                           | `city`, `location`, `country`                                       |
| `latitude`, `longitude`                                 | `latlng[0]` split on the comma; omitted when empty                  |
| `salary`, `salary_min`, `salary_max`, `salary_currency` | `salary`, `salaryNHide_exact`, `salaryTHide_exact`, `currency_unit` |
| `contract_type`                                         | `type`                                                              |
| `experience`                                            | `experience_text`                                                   |
| `skills`                                                | `skills`                                                            |
| `description_html`, `description_text`                  | `description_raw`, converted to text                                |
| `date_posted`, `apply_by`                               | `created`, `applyBy`                                                |
| `is_sponsored`                                          | `sponsored`                                                         |
| `job_source`                                            | `jobSource`                                                         |
| `scraped_at`                                            | run clock                                                           |

Every other raw key is kept under its original name, except `description` and `description_raw` which would duplicate the normalized description.

## Rejected candidates

| Candidate                                   | Evidence                                                                                                      | Why rejected                                             |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------- |
| HTML search page `/job/jsearch/q/<keyword>` | Same challenge as the API; needs parsing for fewer fields                                                     | The JSON API is one request and complete                 |
| `mobapp.rozee.pk` app API                   | The seeker APK builds `https://mobapp.rozee.pk%s/`; no path or header recovered                               | No verified route, so it is not used                     |
| `hiring.rozee.pk`                           | HTML without the job JSON                                                                                     | No structured records                                    |
| Browser session as the first path           | A solve costs 20 to 120 s and a hard-flagged pool never clears, so build `1.0.33` burned 12 m 54 s and failed | Browser is recovery only, behind the three HTTP attempts |
| Pure HTTP only, no browser                  | Build `1.0.38`: eight fresh addresses, eight `403`s, run failed                                               | A browser-backed session is kept as the recovery         |
| Apify Unblocker group                       | `proxy connection failed`; the plan reports the monthly unit limit exceeded                                   | Unavailable to this account right now                    |
| Longer waits on a flagged address           | Still `403` after 4 to 5 minutes at one request per minute                                                    | The block outlasts a run; only a new address helps       |

## Failure log (append-only: date, what, symptom, cause, fix)

| Date       | Run / probe                                                      | Symptom                                                                                                                                                      | Cause                                                                                                                                          | Fix and catching check                                                                                                                   |
| ---------- | ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| 2026-10-29 | `YWsXNcaWDANJMHENN`                                              | 403 on the first page, 2 attempts                                                                                                                            | Cloud egress challenged                                                                                                                        | Route escalation and backoff added                                                                                                       |
| 2026-11-12 | `RaIzF0mGWJC3cMM75`                                              | 403 on datacenter, residential PK and US; `Proxy rejected the CONNECT tunnel with status code 590`                                                           | Datacenter-first routing and a proxy connection failure                                                                                        | Residential Pakistan moved first                                                                                                         |
| 2026-11-12 | `AUsatTpzFubmBCei1`                                              | Python build 403 everywhere, no Chromium binary                                                                                                              | Blocked egress plus an unusable browser runtime                                                                                                | Python build dropped                                                                                                                     |
| 2026-11-12 | `cOL6J8hfnsnflcf5A`                                              | Four 403s, recovered on attempt 5 after 395 s                                                                                                                | Request burst kept the egress blocked                                                                                                          | 20 s page spacing added                                                                                                                  |
| 2026-11-12 | `wfaq6xqcDM1bOyxeg`                                              | Challenge on all five attempts across three routes in 166 s                                                                                                  | Every attempted address was flagged                                                                                                            | No code fix possible; the challenge outlasts a run                                                                                       |
| 2026-11-25 | `dsTg0BDex1G73HeMZ`                                              | None; 20 unique jobs in 11.1 s                                                                                                                               | Healthy residential Pakistan route                                                                                                             | Build verified on Apify Cloud                                                                                                            |
| 2026-11-25 | `GpedsnWn3FjxMsuE2`                                              | Three 403s, recovered on attempt 4 in 122 s                                                                                                                  | First three addresses were flagged                                                                                                             | Bounded route escalation recovered                                                                                                       |
| 2026-12-10 | local run, `storage/local-rebuild-2026-12-10.log`                | Four 403s, recovered on attempt 5 after 68 s                                                                                                                 | The IP was inside a challenge window created by earlier probes                                                                                 | Recovery loop rewritten to rotate route on a challenge instead of waiting on the burned address                                          |
| 2026-12-10 | profile audit                                                    | The ladder asked impit for `chrome136`, `firefox144`, `okhttp5`, `ios18`                                                                                     | `okhttp5` and `ios18` only exist from impit 0.14.10; the versioned Chrome and Firefox names were valid                                         | Ladder removed; one `chrome` client per route, because a challenge follows the address, not the profile                                  |
| 2026-12-10 | headless Chromium probe                                          | Challenge page after 28 s, no `cf_clearance`, API still 403 with the browser cookies                                                                         | Headless detection, so a browser bootstrap does not solve it                                                                                   | Browser bootstrap rejected; no browser dependency added                                                                                  |
| 2026-12-10 | recovery-window probe                                            | 403 for five consecutive minutes at one request per minute, then a 30 s timeout                                                                              | The block follows the address and outlasts any in-run wait                                                                                     | Waits on the same address removed; only route rotation and one final 20 s wait remain                                                    |
| 2026-12-10 | `apify push`                                                     | `dockerfile` and `readme` paths in `.actor/actor.json` resolved inside `.actor/`                                                                             | Paths are relative to `.actor/`, root files need `../`                                                                                         | Both paths changed to `../`; the push and the build now resolve                                                                          |
| 2026-12-10 | `vJ5nQQpf4oleoqled`, build `1.0.25`                              | 403 on residential PK, residential US, datacenter, then residential PK again in 27 s                                                                         | Every Apify egress address in the challenge window                                                                                             | Route rotation kept; the run now reports the challenge instead of spending 166 s on it                                                   |
| 2026-12-10 | proxy probe, requested country `GB`                              | `Proxy authentication required` on the requested route                                                                                                       | The account's residential entitlements are limited to PK and US                                                                                | Requested route still fails over to the default tiers; no code change                                                                    |
| 2026-12-10 | `apify/playwright-scraper` run                                   | `net::ERR_CONNECTION_CLOSED` then a 60 s timeout on residential PK                                                                                           | Chromium could not reach the site through that route at all                                                                                    | Real-browser extraction rejected; no browser dependency added                                                                            |
| 2026-12-10 | global residential probe                                         | 403 on the unpinned residential pool, PK, US, and datacenter                                                                                                 | The challenge covered every available egress pool                                                                                              | No extra tier added; the existing plan already covers the pools the account owns                                                         |
| 2026-12-10 | `ij3YdPHIbEH2uBe9t`, build `1.0.26`                              | PK timed out at 30 s, US returned 403, datacenter returned 200; 47 s total                                                                                   | Only the datacenter address was clean at that minute                                                                                           | Route rotation recovered with no manual retry; 20 unique jobs in dataset `RNpfiUADfbxBpuxBt`                                             |
| 2026-12-10 | local run after the window closed                                | 20 jobs in 2.07 s on the first attempt                                                                                                                       | Clean address                                                                                                                                  | Confirms the contract and the parser; `npm test` covers the challenge path                                                               |
| 2026-12-10 | profile matrix, 2 pools × 6 profiles                             | 24 requests across 12 distinct IPs, all `403`; the same five profiles returned `200` ten minutes later from one address                                      | The block sits on the address and lifts on its own schedule                                                                                    | No profile ladder; `chrome` kept, all five profiles verified equal on a clean address                                                    |
| 2026-12-10 | `kURe5gAHUbsjpR66C`, then `NHqQTPQWcLh9PUAek`                    | Every route `403` at 08:04; the same input succeeded on residential PK first try at 08:09 (3 s)                                                              | The pool-level block lifted in five minutes                                                                                                    | One deliberate retry instead of a loop; no code change                                                                                   |
| 2026-12-10 | run `jKUg4gcVabpqsGib3`, input `admin`, 100 jobs                 | Four `403`s across PK, US and datacenter, then the run failed after 27 s                                                                                     | The old budget was a single pass, too short for a block that lifts minutes later                                                               | Three passes with a 60 s pause; `npm test` asserts nine attempts for a three-route plan                                                  |
| 2026-12-10 | run `MGS66oPMChIfA0xgw`, build `1.0.28`                          | Six `403`s over two full passes, then `200` on attempt 7; 53 of 100 jobs saved                                                                               | The block lifted two minutes into the run                                                                                                      | The three-pass budget recovered the input that failed at 08:31; pages at offset 20 and 40 needed no retry                                |
| 2026-12-10 | run `Uh4AvLABPhJ2rCRfO`, `apify/playwright-scraper`              | Three 60 s navigation timeouts, then `net::ERR_CONNECTION_CLOSED`                                                                                            | That image runs headless; the challenge never cleared                                                                                          | Headful path tested separately with patchright                                                                                           |
| 2026-12-10 | Scrapling probe `0.1.5`, Apify PK                                | Challenge cleared in ~25 s; 5 pages returned 20/20/20/12 jobs at 1.5–4.2 s each, 49 s total                                                                  | A real headful Chrome can answer the managed challenge                                                                                         | Browser fallback built with patchright; HTTP stays the first path                                                                        |
| 2026-12-10 | Node probe `0.1.1`, Apify PK                                     | Challenge cleared; 3 pages 20/20/20 in 54 s                                                                                                                  | Same engine, Node packaging                                                                                                                    | No Python port needed; the fallback lives in the Node actor                                                                              |
| 2026-12-10 | run `N8fHz1owbeQuvjhwD`, `UNBLOCKER` group                       | `proxy connection failed` on both attempts, then recovered on residential PK at attempt 6                                                                    | The Unblocker group is not enabled on the Free plan                                                                                            | Not made the default; documented as unavailable until the plan enables it                                                                |
| 2026-12-10 | run `Xlg2TJE7F9I7lvwRI`, build `1.0.33`                          | Six browser attempts, all "challenge did not clear" in 120 s                                                                                                 | Every route was hard-flagged; 120 s was not enough                                                                                             | Attempts reduced to one pass over the routes                                                                                             |
| 2026-12-10 | pool probe `U1WVDKNerKefYjT3d`                                   | PK reported "cleared" in 5.8 s with URL `chrome-error://chromewebdata/`; global residential stayed challenged 180 s                                          | A title that is not "Just a moment" also matches an error page                                                                                 | `readPageState` now requires the rozee.pk origin and real body text; `test/browser.test.js` covers it                                    |
| 2026-12-10 | run `FXHCfmgpq0uhxfkmm`, build `1.0.36`                          | Browser request at offset 40 returned `403` and the run stopped at 40 of 55 jobs                                                                             | The clearance expired mid-run                                                                                                                  | `fetchWithRecovery` re-solves once and retries the same offset; the next run saved all 55                                                |
| 2026-12-10 | rebuild probe, local direct and impit `chrome`                   | `www.rozee.pk/`, `/job/jsearch/q/...`, the API POST and GET, and `mobapp.rozee.pk/` all returned `403` `Just a moment...` with `cf-ray …-KHI`                | This machine's address is challenged; the site itself is serving                                                                               | Rebuild does not rely on a direct connection for anything                                                                                |
| 2026-12-10 | same URLs through `r.jina.ai`                                    | Real home page (97 KB) and `mobapp.rozee.pk` redirecting to `www`                                                                                            | A clean address reads the site normally, so the challenge is per address                                                                       | Confirms address rotation as the recovery, not a site change                                                                             |
| 2026-12-10 | `pk.rozee.seeker` APK, version code 125                          | App builds `https://mobapp.rozee.pk%s/`; no endpoint path or header recovered from the string pool                                                           | The app uses a single formatted host, and the paths need a full decompile                                                                      | Mobile route stays rejected; the web API already returns every field                                                                     |
| 2026-12-10 | rebuild, pure HTTP build `1.0.38`                                | Eight fresh addresses across PK, US and datacenter, eight `403`s; `cf-ray` in KHI, LHE, IAD and DFW; run failed in 58 s                                      | Every pool was inside a challenge window, and no HTTP client can answer a managed challenge                                                    | HTTP attempts cut to three; the proven browser recovery was restored behind them                                                         |
| 2026-12-10 | run `jjBGWI1CxYvj7fHng`, build `1.0.39`, 20 jobs                 | First HTTP attempt answered in 3.9 s, 20 of 20 jobs, 90 fields, 20 unique ids                                                                                | Clean address, so the browser never opened                                                                                                     | Default run is a single request; dataset `cErbe5DCjHRmfAZet`                                                                             |
| 2026-12-10 | run `NdohLwIzclXqgIxNY`, build `1.0.39`, 40 jobs                 | Offset 0 in 3.9 s, offset 20 after the 20 s pace, 40 of 40 jobs, 26 s total                                                                                  | Page two reused the client from page one                                                                                                       | `npm test` asserts the page loader stays on HTTP while it answers                                                                        |
| 2026-12-10 | run `GaLxAWdpYd2irDch4`, build `1.0.39`, `useApifyProxy: false`  | HTTP `403` at once, browser opened on the direct connection, "challenge did not clear" after 90 s, run failed cleanly                                        | A datacenter address with no proxy cannot pass the managed challenge                                                                           | Promotion path proven; failure is bounded and the dataset stays empty. Window put back to 120 s, which is what produced the 55-job solve |
| 2026-12-10 | run `oEsD4XjSeObUqe669`, build `1.0.40`, default input           | 20 of 20 jobs in 4.2 s on the first HTTP attempt                                                                                                             | Clean address                                                                                                                                  | Final QA run: `Succeeded`, non-empty dataset `mQnMNWgkR3DDFVLEp`                                                                         |
| 2026-12-10 | run `ODVUzWOPAqXmqRxWV`, build `1.0.41`, default input           | All HTTP routes `403`; first browser route failed after 120 s; next route cleared and the run saved 20 of 20 in 2 m 55 s                                     | A challenge window was open, so the solve was the only way in                                                                                  | Recovery path proven end to end in the current build; dataset `A60DKL1CJtkD1iNJs`                                                        |
| 2026-12-10 | run `vTsc5TA75UHCGd1Wl`, build `1.0.41`, unpinned residential    | `403` at `GRU`, `403` at `KHI`, `403` at `ORD`; browser failed on the global pool with `chrome-error`; residential PK cleared and saved 20 of 20 in 2 m 18 s | Country does not predict the outcome, and one global-pool address could not reach the site at all                                              | Plan no longer pins Pakistan: global residential first, PK and US kept as separate pools, a pinned request moves its pool to the front   |
| 2026-12-10 | run `YBAX28BwsIKZ62XEs`, build `1.0.42`, default input           | HTTP `403` from `PRG`, `LHE`, `IAD`, `ORD`; browser on the global pool failed after 120 s; residential PK cleared and saved 20 of 20 in 2 m 54 s             | The default plan did not pin a country, and the global pool was the worst of the four in this window                                           | Plan reverted to Pakistan first: `1.0.43`; the global pool stays second as extra addresses                                               |
| 2026-12-10 | run `Zaf3fltcNDKmAV08E`, build `1.0.43`, default input           | Residential Pakistan answered on the first attempt in 2.5 s, 20 of 20 jobs                                                                                   | Pakistan-first plan in a clean minute                                                                                                          | Revert confirmed: the default run is a single request again                                                                              |
| 2026-12-10 | runs `w2E9eOKMfBXoyXTrf` and `bjIjnDDHYBD9rcJcz`, build `1.0.44` | Challenge cleared in 11 s and 16 s; first page in 1.7 s and 1 s; 20 of 20 in 14 s, 40 of 40 over two pages in 41 s                                           | The clearance cookie, the same address and the captured user agent are enough for impit, so the browser does not need to stay on the data path | Browser moved to the front; HTTP-first rotation removed together with `page-loader.js`                                                   |
| 2026-12-10 | run `1.0.45`, build `1.0.45`                                     | PK failed in 127 s, "any country" cleared in 113 s, 20 jobs saved, then offset 20 lost the clearance and renewal failed                                      | The clearance expired between pages and the same address could not be re-cleared                                                               | Loader opens a fresh session when renewal fails; new test covers it                                                                      |
| 2026-12-10 | run `1.0.46`, build `1.0.46`                                     | All four browser routes stayed challenged for about 8.5 min; run failed before the first page                                                                | Hard window: no Apify pool could clear the challenge                                                                                           | No code change; the same input succeeded at 15:13 and failed at 15:18, so the window is the variable                                     |
| 2026-12-15 | local run, persistent-context Patchright, 3 jobs                  | PK and global residential stayed challenged 120 s each; US cleared in 91 s; first HTTP page hit `403`, the same route re-cleared, then 3 of 3 jobs saved | Persistent context cleared where the plain launch shape had failed routes, and the existing clearance-renewal path still works                              | `browserLaunchOptions` test covers channel, headed, `viewport: null`, proxy; temp profiles cleaned up                                 |
| 2026-12-15 | cloud run `dCFXuqvcYs4PyxsZ0`, build `1.0.48` (aborted)           | PK, global and US residential each failed after about 125 s; datacenter cleared in 16 s; first impit page got `403`, same-route renewal failed, run reopened from route 1 and was aborted at 13 min | Impit with the captured clearance cookie and UA is refused even from the same proxy session; the cleared browser itself is not                              | Removed impit; pages fetch inside the cleared Patchright page; datacenter moved to route 2; cloud rerun `f4uJ9a1Q7ePu7tjgz` on `1.0.49` saved 20/20 in 2 m 30 s |
| 2026-12-15 | cloud run `f4uJ9a1Q7ePu7tjgz`, build `1.0.49`, default input      | PK failed in 3 s (`about:blank`), datacenter failed after 125 s, global failed in 7 s (`about:blank`), US cleared in 16 s; first in-browser page returned 71 matches, 20 of 20 jobs saved | In-browser fetch works immediately after clearance; no second HTTP client is needed                                                               | Final QA run `1.0.49`: `SUCCEEDED`, dataset `61h69WmzJPviOQOF1`, 20 rows; local rerun with persistent context saved 3 of 3                      |
| 2026-12-15 | cloud run `i1Lt2tdXajAcx0qt3`, build `1.0.50`, default input      | PK failed after 125 s, datacenter cleared in 16 s; one in-browser search call returned 71 matches, 20 of 20 jobs saved in 3 s after clearance | Same API-only path; no detail-page requests, full descriptions come from `description_raw`                                                      | Trailing 20 s wait skipped after the last page by the `offset >= numFound` check; `SUCCEEDED`, dataset `uyBKssdpZiEJARN9V`                  |
| 2026-12-15 | cloud run `UWOcsZ52KjknJG47P`, build `1.0.51`, 100 jobs         | Four pages fetched back to back in 7.4 s after clearance; 71 of 71 jobs saved, 0 challenge mid-run                                                    | Reusing the one cleared browser page and its cookie jar is fast enough without inter-page waits                                                        | Removed 20 s page delay; route timeout lowered to 60 s; `SUCCEEDED`, dataset `tMcqTTr14Mox3gXO0`                                              |
| 2026-12-15 | cloud run `ly9zmGjjmgIwBeFqK`, build `1.0.52`, 100 jobs          | All four routes failed (64 s, 66 s, 71 s, 126 s): hard challenge window; datacenter and US that cleared earlier in the day were blocked here | Hard window affects every pool; longer timeout is not the fix                                                                                            | Route order changed based on the day's earlier runs, last route keeps 120 s; run fails cleanly, no fake data                                       |
| 2026-12-15 | cloud run `kclxLrveYjYDqr4ca`, build `1.0.52`, default input     | Datacenter 64 s and US 66 s failed; Pakistan cleared in 15 s; first in-browser API call returned 71 matches, 20 of 20 jobs saved in 3 s | Route timeouts and the cleared-session reuse work as built; only the clearance route was slow                                            | Final build `1.0.52` QA: `SUCCEEDED`, dataset `KDDmh8gnGt4afiDel`, 20 rows                                                                     |
