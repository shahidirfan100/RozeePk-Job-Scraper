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
4. Request replay with token (`rzTkn`) confirmed stable JSON responses.

## Candidate Endpoint Ranking

| Endpoint | JSON | Field Count | Auth | Pagination | Score |
|---|---:|---:|---|---|---:|
| `POST /services/job/jobSearch` | Yes (+30) | ~90/job (+25) | No auth token from page (+20) | `filters[fpn]` offset (+15) | **90** |
| `GET /job/jsearch/q/...` (HTML with embedded object) | No direct JSON (+0) | High but embedded (+10) | None (+20) | URL path paging (+15) | 45 |

Selected winner: `POST /services/job/jobSearch` (score 90).

---

## Selected API

- Endpoint: `https://www.rozee.pk/services/job/jobSearch`
- Method: `POST`
- Content-Type: `application/x-www-form-urlencoded`
- Auth: No account auth. Requires page token `rzTkn` extracted from search HTML (`var rzTkn = '...'`).
- Pagination: `filters[fpn]` in steps of 20 (`0, 20, 40, ...`)
- Key request params:
  - `jobType=Default`
  - `filters[q]=<keyword or all>`
  - `filters[fpn]=<offset>`
  - `uid=`
  - `rzTkn=<token>`

### Fields available (sample)

`jid`, `permaLink`, `title`, `company`, `company_name`, `city`, `country`, `type`, `created`, `created_at`, `modified_at`, `applyBy`, `skills`, `skills_exact`, `experience_text`, `salaryNHide_exact`, `salaryTHide_exact`, `industry_exact`, `careerLevel_Id`, `cityId_exact`, `provinceId_exact`, `latlng`, `jobSource`, `whereFrom`, `sponsored`, `displayDate`, and many more.

- Estimated field count per job record: ~90
- Previous mapped field count: ~13

This API clearly extends dataset depth while remaining fast and stable for QA runs.

## Runtime Strategy

- Primary flow: one HTML bootstrap request to `GET /job/jsearch/q/<keyword>` to obtain `rzTkn`, cookies, and the first embedded payload
- Pagination flow: sequential `POST /services/job/jobSearch` requests with the same cookie jar and token
- Pagination param: `filters[fpn]` in steps of `20`
- Blocking avoidance:
  - keep requests sequential instead of queued/concurrent
  - preserve the same cookie jar for bootstrap + API pagination
  - add Firefox-like headers, `Origin`, `Referer`, and `X-Requested-With`
  - rotate proxy/session and refresh `rzTkn` if a page returns `403`, `429`, or challenge HTML

## Rejected Approach

- `CheerioCrawler` queue-based pagination against the same API was rejected because it caused intermittent `403` responses and early stop behavior on Rozee for some keywords.
- Playwright Firefox fallback was reviewed but is not currently required because the API works with direct HTTP requests when the session, token, and pacing are handled correctly.
