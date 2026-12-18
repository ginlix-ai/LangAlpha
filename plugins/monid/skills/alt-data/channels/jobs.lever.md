---
channel: jobs.lever
summary: Open roles on a company's Lever job board by site name (e.g. Palantir), up to 100 a page · $0.00015
aliases: [lever, hiring, job postings, open roles, job openings, careers page, hiring signal, recruiting, 招聘, 职位, 岗位]
inputs:
  company: {type: string, required: true}
  skip: {type: integer, minimum: 0, maximum: 10000}
  limit: {type: integer, minimum: 1, maximum: 100}
fields: [id, title, location, team, commitment, workplace_type, url, description]
---
What a company on Lever is hiring for: teams, locations, commitment and workplace type.

- `company` is the name in `jobs.lever.co/<company>` (`palantir`).
- A company without a Lever board returns no jobs, not billed: Spotify did. Try jobs.greenhouse or jobs.ashby.
- No search, no posting date and no pay field: page through the board and group by `team` or `location`.
- Each `description` runs to 4,000 to 10,000 characters; keep `limit` small when you only need titles.
- Pass a result's `next` as `skip`.

Inputs: {"company": "palantir", "limit": 10}

Sample:
{"id": "ac978161-6f46-4f6b-ad9e-a258e642751c", "title": "Administrative Business Partner", "location": "London, United Kingdom", "team": "Administrative", "commitment": "Full-time", "workplace_type": "onsite", "url": "https://jobs.lever.co/palantir/ac978161-6f46-4f6b-ad9e-a258e642751c", "description": "A World-Changing Company\n \nPalantir builds the world’s leading software for data-driven decisions a…"}

Checked 2026-12-17: 1 of 2 runs usable · 5.4 s · $0.00015 a page.
