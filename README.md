# Rozee.pk Jobs Scraper

Extract comprehensive job listings from Rozee.pk, Pakistan's leading job portal. Collect job titles, companies, locations, salaries, required skills, and more at scale. Perfect for job market research, recruitment analytics, and career trend analysis.

## Features

- **Fast Data Collection** — Extracts jobs directly from search results efficiently
- **Flexible Filtering** — Search by keyword, location, or both
- **Complete Job Data** — Captures titles, companies, salaries, skills, and descriptions
- **Auto Pagination** — Automatically navigates through all result pages
- **Reliable Output** — Clean, structured JSON data ready for analysis

## Use Cases

### Job Market Research
Analyze the Pakistani job market to understand demand for specific roles. Track which skills are most requested and identify salary trends across different cities.

### Recruitment Intelligence
Monitor competitor job postings and industry hiring patterns. Build comprehensive databases of job opportunities for recruitment platforms.

### Career Analytics
Gather data on job requirements, experience levels, and skill demands. Help job seekers understand market expectations for their target roles.

### Salary Benchmarking
Collect salary information across roles and locations. Create compensation reports and benchmarking analyses for HR teams.

---

## Input Parameters

| Parameter | Type | Required | Default | Description |
|-----------|------|----------|---------|-------------|
| `keyword` | String | No | — | Job search keyword (e.g., 'Software Engineer') |
| `location` | String | No | — | City or region filter (e.g., 'Lahore', 'Karachi') |
| `results_wanted` | Integer | No | `20` | Maximum number of jobs to scrape |
| `max_pages` | Integer | No | `10` | Maximum search result pages to visit |
| `proxyConfiguration` | Object | No | Residential | Proxy settings for reliable access |

---

## Output Data

Each job in the dataset contains:

| Field | Type | Description |
|-------|------|-------------|
| `job_id` | String | Unique job identifier |
| `url` | String | Direct link to job posting |
| `title` | String | Job title |
| `company` | String | Hiring company name |
| `location` | String | Job location(s) |
| `salary` | String | Salary information if available |
| `contract_type` | String | Employment type |
| `experience` | String | Required experience level |
| `skills` | Array | List of required skills |
| `description_text` | String | Full job description |
| `date_posted` | String | When the job was posted |

---

## Usage Examples

### Basic Keyword Search

Search for software engineering jobs:

```json
{
    "keyword": "software engineer",
    "results_wanted": 50
}
```

### Location-Specific Search

Find jobs in Lahore:

```json
{
    "keyword": "marketing",
    "location": "Lahore",
    "results_wanted": 100
}
```

### Large Scale Collection

Collect all available jobs for a broad keyword:

```json
{
    "keyword": "developer",
    "results_wanted": 500,
    "max_pages": 30
}
```

---

## Sample Output

```json
{
    "source": "rozee.pk",
    "job_id": "1234567",
    "url": "https://www.rozee.pk/software-engineer-jobs-1234567",
    "title": "Senior Software Engineer",
    "company": "Tech Company Pakistan",
    "location": "Lahore",
    "salary": "PKR 200,000 - 350,000",
    "contract_type": "Full-time",
    "experience": "3-5 years",
    "skills": ["JavaScript", "React", "Node.js", "MongoDB"],
    "description_text": "We are looking for a Senior Software Engineer...",
    "date_posted": "Jan 15, 2026",
    "scraped_at": "2026-01-22T10:30:00.000Z"
}
```

---

## Tips for Best Results

### Choose Effective Keywords
- Use specific job titles for targeted results
- Try variations like "developer" vs "engineer"
- Combine with location for focused searches

### Optimize Collection Size
- Start small (20-50 results) for testing
- Increase for production data collection
- Balance speed vs. data quantity

### Proxy Configuration
For reliable results, residential proxies are recommended:

```json
{
    "proxyConfiguration": {
        "useApifyProxy": true,
        "apifyProxyGroups": ["RESIDENTIAL"]
    }
}
```

---

## Integrations

Connect your data with:

- **Google Sheets** — Export for analysis and reporting
- **Airtable** — Build searchable job databases
- **Slack** — Get notifications for new jobs
- **Webhooks** — Send to custom endpoints
- **Make** — Create automated workflows
- **Zapier** — Trigger actions based on job data

### Export Formats

Download data in multiple formats:

- **JSON** — For developers and APIs
- **CSV** — For spreadsheet analysis
- **Excel** — For business reporting
- **XML** — For system integrations

---

## Frequently Asked Questions

### How many jobs can I collect?
You can collect all available jobs matching your search criteria. The practical limit depends on search specificity.

### Does it handle pagination automatically?
Yes, the scraper automatically navigates through result pages until reaching your desired count.

### What if some fields are empty?
Some jobs may not have all information (salary, for example). Missing data will show as null.

### How often is Rozee.pk data updated?
Jobs are scraped in real-time from the live website, so you always get current listings.

### Can I filter by experience level?
Currently, filtering is by keyword and location. Include experience terms in your keyword for targeted results.

---

## Support

For issues or feature requests, contact support through the Apify Console.

### Resources

- [Apify Documentation](https://docs.apify.com/)
- [API Reference](https://docs.apify.com/api/v2)
- [Scheduling Runs](https://docs.apify.com/schedules)

---

## Legal Notice

This actor is designed for legitimate data collection purposes. Users are responsible for ensuring compliance with website terms of service and applicable laws. Use data responsibly and respect rate limits.