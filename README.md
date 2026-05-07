# Ezuvex — Amazon Lead Finder v3 (Bulletproof Edition)

A serverless tool that finds Amazon brands by niche/country, enriches them with website + contact data, and recommends Ezuvex services for each lead.

## What changed in v3 (the fixes)

| Problem in v2 | Fix in v3 |
|---|---|
| ❌ Amazon blocked Vercel's IP → "Could not reach Amazon" | ✅ Multi-strategy scraper: ScraperAPI/ScrapingBee proxy support, mobile fallback, retry with backoff |
| ❌ Empty results when scrape fails | ✅ Curated fallback brand database (15 niches) — user always sees data |
| ❌ Sequential enrichment too slow → Vercel 10s timeout | ✅ Parallel ThreadPoolExecutor (6 workers) — 5x faster |
| ❌ DuckDuckGo rate-limit broke website discovery | ✅ Bing fallback when DuckDuckGo fails |
| ❌ No caching — repeat searches re-scraped | ✅ In-memory 30-min cache |
| ❌ Vague error messages | ✅ Clear `source` + `warning` field tells user exactly what happened |
| ❌ 10s function timeout | ✅ `maxDuration: 60` in vercel.json |

## Quick deploy

```bash
# 1. Install deps
pip install -r requirements.txt

# 2. Run locally
python api/index.py
# Open http://localhost:5000

# 3. Deploy to Vercel
vercel --prod
```

## Enable LIVE Amazon scraping (recommended)

Vercel's IPs are heavily rate-limited by Amazon. To get real-time data instead of the curated fallback database, use a scraping proxy:

### Option A — ScraperAPI (1000 free requests/month)
1. Sign up: https://www.scraperapi.com
2. Get your API key
3. In Vercel dashboard → Settings → Environment Variables, add:
   ```
   SCRAPERAPI_KEY = your_key_here
   ```
4. Redeploy

### Option B — ScrapingBee (1000 free credits)
1. Sign up: https://www.scrapingbee.com
2. Add env var: `SCRAPINGBEE_KEY = your_key_here`

### Option C — your own proxy
Set `PROXY_URL = http://user:pass@proxy.example.com:8080`

## Verify it's working

```bash
curl https://your-app.vercel.app/api/health
```

Look for `"scraperapi_enabled": true` in the response.

## API

| Endpoint | Method | Body |
|---|---|---|
| `/api/search` | POST | `{ "niche": "Kitchen", "country": "US", "count": 10 }` |
| `/api/countries` | GET | — |
| `/api/niches` | GET | — |
| `/api/services` | GET | — |
| `/api/health` | GET | — |

### Response shape

```json
{
  "leads": [...],
  "total": 10,
  "country": { "domain": "amazon.com", "flag": "🇺🇸", "name": "United States" },
  "niche": "Kitchen",
  "source": "live_scrape",   // or "fallback_db"
  "warning": null            // populated if fallback was used
}
```

## How fallback mode works

If Amazon blocks all requests AND the curated DB has the niche, you get real Amazon brands (Lodge, OXO, Cuisinart, etc.) with their real websites — the system then live-scrapes their websites for emails/phones/socials. So even in fallback mode you still get fresh contact data for each lead.

## Tech

- Python 3.11 / Flask
- BeautifulSoup4 + lxml
- ThreadPoolExecutor for concurrent enrichment
- Vercel serverless (`@vercel/python`)
- Vanilla JS frontend (no framework, no build step)
