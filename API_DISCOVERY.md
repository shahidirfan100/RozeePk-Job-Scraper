# API Discovery

## Existing Actor Audit

Current actor extracted these core fields from browser-loaded page data:

- `job_id`
- `url`
- `title`
- `company`
- `location`
- `salary`
- `contract_type`
- `experience`
- `skills`
- `description_html`
- `description_text`
- `date_posted`
- `scraped_at`

### Missing high-value fields

Useful fields not consistently mapped before:

- `applyBy`
- `created_at`
- `modified_at`
- `industry_exact`
- `careerLevel_Id`
- `cityId_exact`
- `provinceId_exact`
- `countryId_exact`
- `latlng`
- `shift_id`
- `min_degreeId_exact`
- `sponsored`
- `jobSource`
- `whereFrom`
- `seoKeywords`
- `salaryNHide_exact`, `salaryTHide_exact`
- `skills_exact`, `skill_exact`
- company permalink/image metadata

## Discovery Process

1. URLScan domain search run for `rozee.pk` public scans.
2. URLScan showed mostly third-party JSON calls for the tested pages.
3. Live network inspection during pagination revealed first-party request:
   - `POST https://www.rozee.pk/services/job/jobSearch`
4. Direct Impit probes confirmed the endpoint returns stable JSON without browser bootstrap state, cookies, or a token.

## Candidate Endpoint Ranking

| Endpoint | JSON | Field Count | Auth | Pagination | Score |
|---|---:|---:|---|---|---:|
| `POST /services/job/jobSearch` | Yes (+30) | ~90/job (+25) | No auth required (+20) | `filters[fpn]` offset (+15) | **90** |
| `GET /job/jsearch/q/...` (HTML with embedded object) | No direct JSON (+0) | High but embedded (+10) | None (+20) | URL path paging (+15) | 45 |

Selected winner: `POST /services/job/jobSearch` (score 90).

---

## Selected API

- Endpoint: `https://www.rozee.pk/services/job/jobSearch`
- Method: `POST`
- Content-Type: `application/x-www-form-urlencoded`
- Auth: None required in direct testing. The endpoint returned valid JSON without search-page cookies, `rzTkn`, `Origin`, `Referer`, or `X-Requested-With`.
- Pagination: `filters[fpn]` in steps of 20 (`0, 20, 40, ...`)
- Key request params:
  - `jobType=Default`
  - `filters[q]=<keyword>`; an empty value and `all` both returned the unfiltered listing set
  - `filters[fpn]=<offset>`
  - `uid=`
- Required request header: `content-type: application/x-www-form-urlencoded; charset=UTF-8`

### Fields available (sample)

`jid`, `permaLink`, `title`, `company`, `company_name`, `city`, `country`, `type`, `created`, `created_at`, `modified_at`, `applyBy`, `skills`, `skills_exact`, `experience_text`, `salaryNHide_exact`, `salaryTHide_exact`, `industry_exact`, `careerLevel_Id`, `cityId_exact`, `provinceId_exact`, `latlng`, `jobSource`, `whereFrom`, `sponsored`, `displayDate`, and many more.

- Estimated field count per job record: ~90
- Previous mapped field count: ~13

This API clearly extends dataset depth while remaining fast and stable for QA runs.

## Verified Direct Request Flow

The Cloudflare-protected HTML search route is not part of the production flow anymore. Direct testing showed that the JSON service is independently usable:

1. Create one `Impit` client with the Chrome TLS profile and reuse it for the run.
2. Send a sequential `POST` to `/services/job/jobSearch` for offset `0`, then offsets `20, 40, ...`.
3. Send only the form content type required by the endpoint. No browser bootstrap, `rzTkn`, cookies, `Origin`, `Referer`, or `X-Requested-With` is needed for the verified JSON response.
4. Treat a valid `response.jobs.basic` array as success, including an empty array when `numFound` is zero.
5. Apply the existing location filter locally after receiving each page, so pagination continues through all keyword matches instead of losing coverage.

### Request-pattern decisions

- **Headers:** `content-type: application/x-www-form-urlencoded; charset=UTF-8` only. Impit supplies the coherent browser/TLS defaults; handwritten User-Agent, `sec-*`, language, and encoding headers were not added.
- **Cookies/sessions:** No cookies or account session are required by this endpoint. One Impit instance and one configured proxy URL are reused for connection/session consistency.
- **Query/body:** Preserve `jobType=Default`, `filters[q]`, `filters[fpn]`, and `uid`. Empty `filters[q]` and `filters[q]=all` both returned the broad listing set in direct tests.
- **Order/concurrency:** Requests remain sequential because offsets are ordered and each page controls the stopping condition. No parallel requests are used.
- **Pacing:** No delay is added to successful requests. The service naturally took approximately 10.7 seconds for ten direct pages in one 200-item probe. Backoff is only used after transport errors, `403`, `429`, `5xx`, HTML challenge bodies, or invalid JSON/schema.
- **Recovery:** Up to four attempts are made per offset. If the user explicitly configured a proxy, a new proxy URL is requested only during recovery; direct cloud egress is otherwise left untouched.
- **Desktop/mobile variants:** No mobile or app variant was selected. The canonical JSON service is richer and directly testable without a mobile-specific header profile.

## Candidate Evidence Matrix

| Candidate | Direct result | Data marker/coverage | Pagination | Decision |
|---|---|---|---|---|
| `POST /services/job/jobSearch` | `200`, JSON, ~178 KB broad response | 20 jobs/page, ~90 source fields/job | `filters[fpn]` offset | **Selected** |
| `GET /services/job/jobSearch` | `200`, JSON | Same broad 20-job response, but no keyword/body pagination contract | Not selected for search | Rejected as less explicit |
| `/sitemap/jobs.xml` | `200`, XML | Current job URLs only | Sitemap traversal, no rich records | Useful fallback/discovery source |
| `/job/detail/<id>` | `200`, HTML | Individual rich page, not a search page | Per-job only | Rejected for bulk collection |
| `/job/jsearch/q/...` | `403`, Cloudflare HTML | No `rzTkn`/`apResp` | Unavailable in Cloud runs | Rejected |
| `/jobs.php` | `403`, Cloudflare HTML | No job JSON | Unknown | Rejected |
| `/search/<slug>` | `403`, Cloudflare HTML | No job JSON | Unknown | Rejected |
| `m.rozee.pk`, `mobile.rozee.pk` | `200` redirect to canonical site | No distinct mobile payload | N/A | Rejected; mobile variant not proven |
| `hiring.rozee.pk/services/job/loadSkillsByKW` | `200`, 20-byte JSON | No job records | N/A | Rejected |

## Rejected Approach

- Patchright persistent Chrome bootstrap was removed after repeated Cloud runs returned `403` or `ERR_INVALID_AUTH_CREDENTIALS` before exposing `rzTkn`/`apResp`.
- The previous token-and-cookie API replay was unnecessarily coupled to that blocked page and could not provide reliable Cloud coverage.
- Queue-based/concurrent pagination was not used; the direct endpoint already provides normal throughput with ordered sequential requests and a shared connection pool.
