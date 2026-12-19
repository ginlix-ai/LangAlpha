---
channel: glassdoor.reviews
summary: "Glassdoor employee reviews by the company's Glassdoor url: pros, cons, sub-ratings · $0.0014 per 20 rows"
aliases: [glassdoor, employee reviews, employee sentiment, workplace, culture, ceo approval, morale, layoffs, 员工评价, 员工满意度, 企业文化]
inputs:
  url: {type: string, required: true}
  limit: {type: integer, minimum: 1, maximum: 40}
  sort: {type: string, enum: [newest, relevance, top_rated]}
  since: {type: string}
  page_token: {type: string}
fields: [id, title, pros, cons, advice, rating, rating_scale, rating_work_life_balance, rating_culture_values, rating_diversity_inclusion, rating_senior_leadership, rating_career_opportunities, rating_comp_benefits, recommend, ceo_approval, business_outlook, job_title, location, is_current_employee, helpful_count, has_employer_response, posted_at, company_name]
---
Employee morale, leadership approval and culture shifts at a company, from current and former staff.

- `url` is the company's Glassdoor Overview or Reviews page with its `E<number>` id (`https://www.glassdoor.com/Reviews/NVIDIA-Reviews-E7633.htm`); find it with a web search.
- Priced per 20 rows of `limit`, rounded up; capped at 40, so a call costs at most $0.0028. Pass a result's `next` as `page_token` with the other inputs unchanged for more; a token lasts 24 hours.
- `since` (`YYYY-MM-DD`) sets the oldest review date. Use `sort` newest for a trend, but sort by `posted_at` yourself: its first rows can be older featured reviews.
- `recommend`, `ceo_approval` and `business_outlook` are one reviewer's answers, not company-wide rates.
- Unreliable: 2 of 5 runs got 503 unavailable after about 87 s, and 3 of 4 on 2026-12-17 never finished (`timed_out`), all uncharged; the run that worked took 24 s. Retry once only when `retryable` is true.
- Ratings run 1 to `rating_scale` (5). `posted_at` is ISO 8601. `advice` (to management) is usually null; `job_title` and `location` are sometimes null.

Inputs: {"url": "https://www.glassdoor.com/Reviews/NVIDIA-Reviews-E7633.htm", "limit": 20, "sort": "newest"}

Sample:
{"id": "106584268", "title": "Great", "pros": "Great for opportunity to grow", "cons": "Very fast pace at times", "advice": null, "rating": 5, "rating_scale": 5, "rating_work_life_balance": 5, "rating_culture_values": 5, "rating_diversity_inclusion": 5, "rating_senior_leadership": 5, "rating_career_opportunities": 5, "rating_comp_benefits": 5, "recommend": null, "ceo_approval": null, "business_outlook": null, "job_title": "Engineer", "location": "Santa Clara, CA", "is_current_employee": true, "helpful_count": 0, "has_employer_response": false, "posted_at": "2026-12-09T22:48:08+00:00", "company_name": "NVIDIA"}

Checked 2026-12-17: 3 of 5 runs usable · 5.9 s · newest review 2 days old · $0.0014 per 20 rows.
