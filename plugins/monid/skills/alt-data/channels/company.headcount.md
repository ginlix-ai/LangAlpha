---
channel: company.headcount
summary: A company's LinkedIn employee count, monthly history and 1 to 12 month growth, by domain · $0.125
aliases: [headcount, employees, employee count, workforce, LinkedIn employees, hiring, layoffs, staff growth, 员工人数, 招聘, 裁员]
inputs:
  company: {type: string, required: true}
fields: [linkedin_official_name, linkedin_username, total_employees, growth_periods, headcount_monthly, date]
---
Workforce momentum: is a company growing or cutting staff, and how fast.

- Expensive: one call costs as much as about 800 job-board pages. Check jobs.workday, jobs.greenhouse, jobs.ashby or jobs.lever first when open roles answer the question.
- `company` is the main domain (`nvidia.com`), not a subdomain. A 404 `Company not found` is not billed and means no data, not zero staff; retry once with the main domain.
- Company totals only: no department breakdown came back.
- `date` is the as-of day of `total_employees`. `growth_periods` is a list of `{month_difference, change_percentage}` (1, 3, 6, 12 months; percent); `headcount_monthly` a list of `{date, employee_count}`, oldest first, with uneven gaps.

Inputs: {"company": "nvidia.com"}

Sample:
{"linkedin_official_name": "NVIDIA", "linkedin_username": "nvidia", "total_employees": 55330, "growth_periods": [{"month_difference": 1, "change_percentage": 1.04}, {"month_difference": 3, "change_percentage": 6.64}], "headcount_monthly": [{"employee_count": 42828, "date": "2025-12-01"}, {"employee_count": 48835, "date": "2026-06-01"}], "date": "2026-12-12"}

Checked 2026-12-17: 1 of 1 runs usable · 9.0 s · data 5 days old · $0.125 a call.
