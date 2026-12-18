---
channel: jobs.greenhouse
summary: Open roles on a company's Greenhouse job board by board name, up to 100 a page · $0.00015
aliases: [greenhouse, hiring, job postings, open roles, job openings, careers page, hiring signal, startups, recruiting, 招聘, 职位, 岗位]
inputs:
  board: {type: string, required: true}
  q: {type: string}
  location: {type: string}
  page: {type: integer, minimum: 1, maximum: 1000}
  limit: {type: integer, minimum: 1, maximum: 100}
  include_content: {type: boolean}
fields: [id, title, link, location, first_published, updated_at, company_name, departments, offices, pay_ranges, content]
---
What a tech company or startup is hiring for: teams, locations, and how recently each role opened.

- `board` is the name in `job-boards.greenhouse.io/<board>`, usually the company in lowercase (`anthropic`, `stripe`).
- A company without a Greenhouse board returns 404, not billed: OpenAI did (it is on jobs.ashby; also try jobs.lever).
- `q` matches the title, `location` the location, both as phrases.
- Pass a result's `next` as `page`.
- `total` is the number of open roles matching. `first_published` and `updated_at` are ISO times. `departments` and `offices` come back empty and `pay_ranges` and `content` (the description) null unless `include_content: true`.

Inputs: {"board": "stripe", "limit": 10}

Sample:
{"id": 8441541, "title": "Account Executive, China (Grower)", "link": "https://stripe.com/jobs/search?gh_jid=8441541", "location": "Singapore", "first_published": "2026-12-06T19:17:18-05:00", "updated_at": "2026-12-15T17:30:36-05:00", "company_name": "Stripe", "departments": [], "offices": [], "pay_ranges": null, "content": null}

Checked 2026-12-17: 2 of 3 runs usable · 4.5 s · newest role 6 h old · $0.00015 a page.
