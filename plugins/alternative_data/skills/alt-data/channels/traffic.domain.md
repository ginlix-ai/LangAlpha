---
channel: traffic.domain
summary: Similarweb traffic for a domain, with monthly visits, 3-month history, ranks and traffic sources · $0.00082
aliases: [web traffic, similarweb, site visits, website visits, monthly visits, bounce rate, traffic sources, site ranking, 网站流量, 访问量]
inputs:
  domain: {type: string, required: true}
fields: [domain, title, category, globalRank, countryCode, countryRank, categoryRank, monthlyVisits, visitsHistory, bounceRate, pagesPerVisit, avgVisitDurationSeconds, trafficSources, topCountries, topKeywords, snapshotUtc]
---
Demand for a company's website: visits and their trend, engagement, where traffic comes from and from which countries.

- A monthly snapshot about 46 days old (`snapshotUtc`, epoch s): good for trends, not this week.
- `domain` without scheme or path (`stripe.com`). Sites under roughly 5K visits a month have no data and cost nothing.
- `visitsHistory` holds three months as `{monthUtc, visits}` (`monthUtc` epoch s); compare those, not the snapshot alone. No unique visitors.
- For competitors to compare against, use traffic.similar-sites.
- `countryRank` is the rank within `countryCode`. `bounceRate` and the shares are fractions of 1. `trafficSources` maps direct, searchOrganic, searchPaid, referrals, socialOrganic, socialPaid, mail, displayAds, affiliate and genAi to a share; `topCountries` is a list of `{countryCode, countryName, share}`; `topKeywords` a list of `{keyword, searchVolume, cpcUsd, estimatedValue}`.

Inputs: {"domain": "stripe.com"}

Sample:
{"domain": "stripe.com", "title": "Stripe | Financial Infrastructure to Grow Your Revenue", "category": "finance", "globalRank": 307, "countryCode": "US", "countryRank": 259, "categoryRank": 16, "monthlyVisits": 126184485, "visitsHistory": [{"monthUtc": 1788220800, "visits": 130128790}, {"monthUtc": 1790812800, "visits": 130766058}], "bounceRate": 0.5585481434095012, "pagesPerVisit": 3.1605670454593637, "avgVisitDurationSeconds": 158.4902113395954, "trafficSources": {"socialOrganic": 0.03920858747880735, "socialPaid": 0.0015723987650194218, "mail": 0.0288325746007941, "referrals": 0.41450814491119714, "searchOrganic": 0.05983085620467413, "searchPaid": 0.011320196155580518, "direct": 0.4035228893047119, "genAi": 0.030375405213275936, "affiliate": 0.0004970459766991821, "displayAds": 0.010331901389240438}, "topCountries": [{"countryCode": "US", "countryName": "United States", "share": 0.3082709014369676}, {"countryCode": "GB", "countryName": "United Kingdom", "share": 0.08147748782861601}], "topKeywords": [{"keyword": "stripe", "cpcUsd": 2.43, "searchVolume": 3010640, "estimatedValue": 3124800}, {"keyword": "stripe login", "cpcUsd": 3.89, "searchVolume": 249600, "estimatedValue": 339020}], "snapshotUtc": 1793491200}

Checked 2026-12-17: 3 of 3 runs usable · 4.6 s · snapshot 46 days old · $0.00082 a call.
