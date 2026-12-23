# App Store Reviews Scraper A2A Agent

A self-hostable [Agent-to-Agent (A2A) protocol v1.0](https://a2a-protocol.org/latest/) Agent Card and JSON-RPC 2.0 server for the public [App Store Reviews Scraper Apify Actor](https://apify.com/benthepythondev/appstore-reviews-scraper). AI agents discover the card at `/.well-known/agent-card.json`, read its two skills, and send tasks to `POST /a2a`. The server runs the Apify Actor, maps the response to A2A task artifacts, and returns normalized App Store review rows or a deterministic review summary.

The Actor reads public Apple App Store customer reviews for any iPhone, iPad or Mac app across 48 country storefronts. It returns one row per review with star rating, title, full text, author name, date, storefront and the app's App Store rating, with optional star filters, sort order and monitor mode for new reviews only. No Apple login or API key is required.

Everything uses the Python standard library (Python 3.9 or newer). There are no third-party dependencies.

## What is in this repository

| File | Purpose |
| --- | --- |
| `server.py` | A2A v1.0 HTTP server: `GET /.well-known/agent-card.json`, `GET /.well-known/agents.json`, `POST /a2a` (JSON-RPC 2.0), `GET /health`. |
| `agent-card.json` | Committed A2A v1.0 Agent Card for the App Store reviews agent. |
| `agents.json` | `agents.json` catalog entry (array format) with the agent's two capabilities and JSON Schemas. |
| `data/appstore-reviews-scraper-actor.json` | Snapshot of the live Apify Store metadata used to build the card. |
| `scripts/generate_card.py` | Regenerates the card, catalog and snapshot from the public Apify Store API (`--write`, `--check`). |
| `tests/test_server.py` | Offline test suite: card schema, JSON-RPC methods, task lifecycle, cancellation, auth, text intent parsing, summary math and a local mock of the Apify API. |
| `Dockerfile` | Container entry point for the server. |

## Quick start

```bash
git clone https://github.com/benthepythondev00/apify-appstore-reviews-scraper-a2a.git
cd apify-appstore-reviews-scraper-a2a
python3 -m unittest discover -s tests -v

export APIFY_TOKEN=<your Apify API token>
export A2A_PUBLIC_URL=https://your-agent-host.example
python3 server.py --host 127.0.0.1 --port 8787
```

`GET /health` returns `{"status": "healthy"}`. The Agent Card is served at `http://127.0.0.1:8787/.well-known/agent-card.json`.

Environment variables:

| Variable | Required | Purpose |
| --- | --- | --- |
| `APIFY_TOKEN` | yes for searches | Apify API token used to run `benthepythondev/appstore-reviews-scraper`. |
| `A2A_PUBLIC_URL` | recommended | Public HTTPS origin baked into the served card and catalog URLs. |
| `A2A_BEARER_TOKEN` | when exposed publicly | When set, `POST /a2a` requires `Authorization: Bearer <token>` and the served card declares the bearer scheme. |
| `APIFY_BASE_URL` | no | Override the Apify API base (default `https://api.apify.com`). |
| `A2A_ACTOR_ID` | no | Override the Actor id (default `benthepythondev~appstore-reviews-scraper`). |
| `A2A_RUN_TIMEOUT` | no | Seconds to wait for one Actor run (default `240`). |

The committed `agent-card.json` and `agents.json` use the RFC 2606 reserved host `https://apify-appstore-reviews-scraper-a2a.example.com` as the deployment placeholder. The server replaces that origin at request time with `A2A_PUBLIC_URL` (or the request `Host` header), so the card served at `/.well-known/agent-card.json` always advertises the real endpoint. If you deploy at `https://agent.example.org`, set `A2A_PUBLIC_URL=https://agent.example.org` and the served interface URL becomes `https://agent.example.org/a2a`.

## Agent Card

The card at `GET /.well-known/agent-card.json` follows the A2A v1.0 AgentCard shape:

- `supportedInterfaces`: one JSON-RPC interface (`protocolBinding: "JSONRPC"`, `protocolVersion: "1.0"`) at `/a2a`.
- `provider`: `benthepythondev`, `https://apify.com/benthepythondev`.
- `documentationUrl` and skill links: the live product page on apify.com.
- `capabilities`: `streaming`, `pushNotifications` and `extendedAgentCard` are `false`.
- `skills`: `appstore.search_reviews` and `appstore.review_summary`.
- Caching headers: `Cache-Control: public, max-age=3600` and an `ETag` (conditional `If-None-Match` returns 304).

The same server serves `GET /.well-known/agents.json`, an array-based multi-agent catalog entry with each capability's `input_schema` and `output_schema` (see [agents.json spec](https://www.a2a-registry.org/resources/agents-json-spec)).

## Skills

### `appstore.search_reviews`

Reads public App Store review pages and returns one normalized row per review. The input maps directly to the Apify Actor input:

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `appIds` | array of strings | `["333903271"]` | Up to 100 App Store app IDs (the digits after `/id` in an App Store URL) or full App Store URLs. When `appIds` is omitted and `appUrls` is supplied, only `appUrls` is read; with both empty the Actor reads the sample app `333903271`. |
| `appUrls` | array of strings | `[]` | Up to 100 full App Store URLs such as `https://apps.apple.com/us/app/x/id333903271`. The app ID is extracted from each URL. |
| `countries` | array of strings | `["us"]` | Up to 48 storefront codes from the supported list: `us`, `gb`, `ca`, `au`, `de`, `fr`, `es`, `it`, `jp`, `cn`, `kr`, `br`, `mx`, `in`, `ru`, `nl`, `se`, `no`, `dk`, `fi`, `pl`, `tr`, `sa`, `ae`, `sg`, `hk`, `tw`, `th`, `id`, `my`, `ph`, `vn`, `nz`, `za`, `ie`, `at`, `ch`, `be`, `pt`, `cz`, `hu`, `ro`, `gr`, `il`, `ar`, `cl`, `co`, `pe`. |
| `maxReviews` | integer | `5` | 0 to 2000 reviews saved per app per country. 0 means up to 500. With a star filter the limit counts only reviews inside the range. Reviews filtered out are not saved and not charged. |
| `sortBy` | string | `"mostRecent"` | `mostRecent`, `mostHelpful` or `both`. `both` merges the newest and most helpful lists, removes duplicate review ids, then applies `maxReviews`, so a popular app can reach up to 2,000 reviews per country. |
| `minRating` | integer | `1` | Keep only reviews with at least this many stars (1 to 5). |
| `maxRating` | integer | `5` | Keep only reviews with at most this many stars (1 to 5). Set `minRating: 1` and `maxRating: 1` for 1-star alerts. |
| `monitorMode` | boolean | `false` | Scheduled new-review mode. The first run for an app and country records a baseline and saves nothing; later runs save only reviews written since the previous run. Seen review ids live in the named key-value store `appstore-reviews-monitor` on the Apify account running the Actor. |
| `delaySeconds` | number | `0.5` | Delay between requests to Apple, from 0.3 to 5 seconds. |

Output artifact: JSON with `skill`, `input`, `count`, `items`, `runId`, `datasetId` and `source` (the apify.com product URL), plus a plain-text summary part. Row fields are `review_id`, `app_id`, `app_name`, `author_name`, `author_uri`, `rating`, `title`, `content`, `version`, `vote_count`, `vote_sum`, `is_edited`, `country`, `review_date`, `updated_date`, `app_url`, `average_user_rating` and `user_rating_count`.

Notes from the Actor's documented behavior:

- `review_date` and `updated_date` are ISO timestamps from Apple's review API; `is_edited` shows whether the reviewer edited the text.
- `version`, `vote_count`, `vote_sum` and `author_uri` are `null` in every row. They came from Apple's customer-review RSS feed, which stopped returning reviews on October 26, 2026, and the App Store review API does not expose them.
- `average_user_rating` and `user_rating_count` are the whole app's App Store rating and rating count in that country, read once per app and country and repeated on every row. They are not computed from the returned review rows.
- When a run finds no rows, the Actor ends `SUCCEEDED` with one marker row `{"status": "no_results", "message": "..."}`. The server drops that marker row and completes the task with `count: 0`, `items: []` and the run status message in `note`.
- Monitor mode writes to the Apify account's named key-value store on the server. The first run for each app and country is a baseline that returns zero rows; later runs return only reviews written after the baseline.
- App Store reviews and author display names are public but personal data. Handle them under applicable data-protection law such as GDPR and Apple's terms.
- A run that ends `FAILED`, `ABORTED` or `TIMED-OUT` produces a failed task carrying the Apify run status message; no rows are invented.

### `appstore.review_summary`

Runs the same App Store review search and computes aggregates from the returned rows only:

- `review_count`, `app_count`, `rated_count`
- `average_rating`: mean of the returned review ratings, rounded to 2 decimals, or `null` when no row has a rating
- `by_rating`: counts for the returned 1 to 5 star values
- `with_title_count`, `with_content_count`, `with_author_count`, `with_date_count`
- `by_country` and `by_app` (top 15 apps by row count)
- `earliest_review_date` and `latest_review_date` across parseable `review_date` values
- `note` reminding that counts are returned rows, that `average_rating` is not the App Store rating, that author names are personal data under GDPR, and that monitor mode starts with a zero-row baseline

No sentiment score is estimated or invented. Rows from an empty run or a monitor baseline are left out of the counts.

## JSON-RPC endpoint

Send JSON-RPC 2.0 requests to `POST /a2a` with the A2A `A2A-Version: 1.0` header. Methods implemented:
`SendMessage`, `GetTask`, `ListTasks`, `CancelTask`. Unsupported capabilities return the A2A error codes:
`-32004` for streaming and extended card requests, `-32003` for push notification configuration, `-32001` for unknown tasks, `-32002` for canceling a finished task, `-32009` for an unsupported `A2A-Version`.

Search example:

```bash
curl -s -X POST http://127.0.0.1:8787/a2a \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "SendMessage",
    "params": {
      "message": {
        "messageId": "msg-1",
        "role": "ROLE_USER",
        "parts": [
          {"data": {"appIds": ["333903271"], "countries": ["us", "gb"], "maxReviews": 100, "sortBy": "mostRecent"}}
        ]
      }
    }
  }'
```

The response is `{"result": {"task": {...}}}` with `status.state` set to `TASK_STATE_COMPLETED` and the rows in `artifacts[0].parts[0].data`. A plain-text part also works: `Get App Store reviews for app 333903271 in us, maxReviews 25` maps to that app, storefront and limit, `Find 1-star reviews for app 389801252 in gb` maps to `minRating=1`, `maxRating=1` and `countries=["gb"]`, `Scrape 100 newest reviews for app 333903271 in us and gb` maps to `maxReviews=100`, `sortBy="mostRecent"` and both storefronts, and `Monitor new reviews for app 333903271 in us` sets `monitorMode=true`. Add `configuration.returnImmediately: true` to return the task before the Actor finishes, then poll `GetTask` or call `CancelTask`.

Summary example: include `"skill": "appstore.review_summary"` in the data part, or write a request such as `Summarize App Store reviews for app 333903271 in us` or `Rating breakdown and review count by country for app 389801252 in us and gb`.

A task is kept in process memory (last 500 tasks) and is not persisted across restarts. Use `historyLength` and `includeArtifacts` on `GetTask` and `ListTasks` to control response size.

## Deploying

Run behind an HTTPS reverse proxy and set `A2A_PUBLIC_URL` to the public origin. Set `A2A_BEARER_TOKEN` whenever the endpoint is reachable from the public internet, because every request runs the paid Apify Actor on the server's Apify account.

```bash
docker build -t appstore-a2a .
docker run --rm -p 8787:8787 \
  -e APIFY_TOKEN=<your Apify token> \
  -e A2A_PUBLIC_URL=https://your-agent-host.example \
  -e A2A_BEARER_TOKEN=<random token> \
  appstore-a2a
```

## Registry discovery

- Agent Card: `https://<your-host>/.well-known/agent-card.json`
- Multi-agent catalog: `https://<your-host>/.well-known/agents.json`
- Public A2A registries can index the card URL once the server is reachable; the A2A protocol discovery guide lists well-known URI and registry mechanisms: https://a2a-protocol.org/latest/topics/agent-discovery/

## Keeping the card current

```bash
python3 scripts/generate_card.py --check   # compares live Apify Store metadata with the committed files
python3 scripts/generate_card.py --write   # refreshes data/appstore-reviews-scraper-actor.json, agent-card.json and agents.json
```

The generator reads the public Apify Store API and needs no key. `--check` exits non-zero if the Actor title, description, version, icon, categories, pricing model or example input drifts from the committed snapshot.

## Pricing and terms

The App Store Reviews Scraper Actor is pay-per-event on Apify. The committed snapshot of the live Store metadata records $0.002 per saved review on the Free plan (tiered down on paid Apify plans) plus a $0.00005 Actor Start event on the Free plan. Reviews outside your star filter and reviews already seen in monitor mode are not saved and not charged. Live prices, plan discounts, limits and terms are on the product page:
https://apify.com/benthepythondev/appstore-reviews-scraper

This project is an independent A2A wrapper around the public Apify Actor. It is not endorsed by Apify or by Apple. The Actor page on apify.com is the authoritative source for pricing and terms. Reviews come from publicly visible App Store pages; handle review text and author names under applicable data-protection law (including GDPR) and Apple's terms.

## License

MIT. See `LICENSE`.
