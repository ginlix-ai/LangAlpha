---
channel: jobs.ashby
summary: Open roles on a company's Ashby job board by board name (AI labs and startups, e.g. OpenAI), with salary, up to 100 a page · $0.00015
aliases: [ashby, hiring, job postings, open roles, job openings, salary, compensation, hiring signal, startups, recruiting, 招聘, 职位, 薪资]
inputs:
  board: {type: string, required: true}
  q: {type: string}
  location: {type: string}
  department: {type: string}
  workplace_type: {type: string, enum: [Hybrid, OnSite, Remote]}
  employment_type: {type: string, enum: [Contract, FullTime, Intern, PartTime, Temporary]}
  page: {type: integer, minimum: 1}
  limit: {type: integer, minimum: 1, maximum: 100}
fields: [job_id, title, link, location, secondary_locations, department, team, posted_at, salary, compensation, pay_components, employment_types, workplace_types, description]
---
What a startup or AI lab is hiring for, with posted dates and published pay bands.

- `board` is the name in `jobs.ashbyhq.com/<board>` (`openai`).
- `q` matches title or description, so it pulls in more than titles: `research` returned roles whose titles do not say research.
- Each `description` runs to about 6,000 characters; keep `limit` small when you only need titles.
- Pass a result's `next` as `page`.
- `total` is the number of open roles matching. `posted_at` is an ISO time. `salary` is the base range as text; `compensation` the full summary text (`$207K – $285K • Offers Equity`); `pay_components` the same as a list of `{compensationType, interval, currencyCode, minValue, maxValue}`, in no fixed order. `secondary_locations` is a list of place names. `workplace_types` (Hybrid, OnSite, Remote) was null on 8 of 10 roles.

Inputs: {"board": "openai", "limit": 10}

Sample:
{"job_id": "5f0c6579-0bfb-4a06-8a43-1dd371499e10", "title": "Research Scientist", "link": "https://jobs.ashbyhq.com/openai/5f0c6579-0bfb-4a06-8a43-1dd371499e10", "location": "San Francisco", "secondary_locations": [], "department": "Research", "team": "Research", "posted_at": "2025-04-05T00:03:14.982+00:00", "salary": "$250K - $445K", "compensation": "$250K – $445K • Offers Equity", "pay_components": [{"compensationType": "EquityCashValue", "interval": "1 YEAR", "currencyCode": "USD", "minValue": null, "maxValue": null}, {"compensationType": "Salary", "interval": "1 YEAR", "currencyCode": "USD", "minValue": 250000, "maxValue": 445000}], "employment_types": ["FullTime"], "workplace_types": null, "description": "By applying to this role, you will be considered for Research Scientist roles across all teams at O…"}

Checked 2026-12-17: 2 of 2 runs usable · 5.1 s · newest role 33 h old · $0.00015 a page.
