---
channel: traffic.similar-sites
summary: The 20 sites Similarweb ranks most similar to a domain, with monthly visits · $0.00083
aliases: [similarweb, competitors, competitor sites, lookalike sites, similar websites, alternatives, peer set, web traffic, 竞品, 竞争对手, 相似网站]
inputs:
  domain: {type: string, required: true}
fields: [domain, similarityRank, similarityScore, category, totalVisits, topCountryRank, description]
---
A company's web competitors by audience overlap, sized by traffic, to build a peer set.

- `domain` without scheme or path (`nvidia.com`). Up to 20 sites, most similar first.
- `totalVisits` is a monthly estimate; for one site's history and traffic sources use traffic.domain.
- `similarityScore` runs 0 to 1; `description` is the site's own blurb, sometimes null.

Inputs: {"domain": "nvidia.com"}

Sample:
{"domain": "asrock.com", "similarityRank": 18, "similarityScore": 0.421281732095746, "category": "Computers_Electronics_and_Technology/Computer_Hardware", "totalVisits": 2820955, "topCountryRank": 21777, "description": null}

Checked 2026-12-17: 2 of 2 runs usable · 5.6 s · $0.00083 a call.
