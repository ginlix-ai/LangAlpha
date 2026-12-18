---
channel: jobs.workday
summary: Open roles on an employer's Workday career site by host, tenant and board, 20 a page · $0.00015
aliases: [workday, hiring, job postings, open roles, job openings, careers page, hiring signal, recruiting, 招聘, 职位, 岗位]
inputs:
  host: {type: string, required: true}
  tenant: {type: string, required: true}
  board: {type: string, required: true}
  query: {type: string}
  offset: {type: integer, minimum: 0, maximum: 10000}
  limit: {type: integer, minimum: 1, maximum: 20}
fields: [title, url, location, posted, requisition_ids]
---
What an employer on Workday is hiring for right now: which roles, where, how fresh.

- Read all three ids off the career site URL: `nvidia.wd5.myworkdayjobs.com/en-US/NVIDIAExternalCareerSite` is host `nvidia.wd5.myworkdayjobs.com`, tenant `nvidia`, board `NVIDIAExternalCareerSite`.
- `query` matches titles and keywords (`CUDA` cut NVIDIA's 2,000 roles to 464); leave it out to list everything.
- Pass a result's `next` as `offset`; at most 20 a page.
- `total` is the number of open roles matching. `posted` is relative text (`Posted Today`, `Posted 21 Days Ago`), and `location` can be a count (`2 Locations`). `requisition_ids` is a list of the employer's job ids.

Inputs: {"host": "nvidia.wd5.myworkdayjobs.com", "tenant": "nvidia", "board": "NVIDIAExternalCareerSite", "query": "CUDA", "limit": 10}

Sample:
{"title": "Manager, CUDA Systems Software", "url": "https://nvidia.wd5.myworkdayjobs.com/en-US/NVIDIAExternalCareerSite/job/US-CA-Santa-Clara/Manager--…", "location": "US, CA, Santa Clara", "posted": "Posted 22 Days Ago", "requisition_ids": ["JR2025632"]}

Checked 2026-12-17: 2 of 2 runs usable · 5.4 s · newest role posted today · $0.00015 a page.
