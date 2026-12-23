#!/usr/bin/env python3
"""Generate the A2A v1.0 Agent Card, agents.json catalog and Actor snapshot for App Store Reviews Scraper.

Reads the public Apify Store API (no key required):
    GET https://api.apify.com/v2/acts/benthepythondev~appstore-reviews-scraper

Usage:
    python3 scripts/generate_card.py --write
    python3 scripts/generate_card.py --check

--write regenerates data/appstore-reviews-scraper-actor.json, agent-card.json and agents.json.
--check compares live Store metadata with the committed files and exits non-zero on drift.
Use --base-url (or A2A_PUBLIC_URL) to change the deployment origin baked into the files.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import pathlib
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SNAPSHOT_PATH = ROOT / "data" / "appstore-reviews-scraper-actor.json"
CARD_PATH = ROOT / "agent-card.json"
AGENTS_PATH = ROOT / "agents.json"

ACTOR_OWNER = "benthepythondev"
ACTOR_NAME = "appstore-reviews-scraper"
ACTOR_API_URL = f"https://api.apify.com/v2/acts/{ACTOR_OWNER}~{ACTOR_NAME}"
ACTOR_PRODUCT_URL = f"https://apify.com/{ACTOR_OWNER}/{ACTOR_NAME}"
PROVIDER_ORG = "benthepythondev"
PROVIDER_URL = f"https://apify.com/{ACTOR_OWNER}"
REPO_URL = "https://github.com/benthepythondev00/apify-appstore-reviews-scraper-a2a"
DEFAULT_BASE_URL = "https://apify-appstore-reviews-scraper-a2a.example.com"
A2A_PATH = "/a2a"
CARD_VERSION = "1.0.0"

SKILL_SEARCH_ID = "appstore.search_reviews"
SKILL_SUMMARY_ID = "appstore.review_summary"

MAX_APPS = 100
MAX_COUNTRIES = 48
MIN_REVIEWS = 0
MAX_REVIEWS = 2000
DEFAULT_MAX_REVIEWS = 5
DEFAULT_APP_ID = "333903271"
DEFAULT_COUNTRIES = ["us"]
MIN_DELAY_SECONDS = 0.3
MAX_DELAY_SECONDS = 5.0
DEFAULT_DELAY_SECONDS = 0.5
SORT_BY_VALUES = ["mostRecent", "mostHelpful", "both"]
DEFAULT_SORT_BY = "mostRecent"
MIN_RATING = 1
MAX_RATING = 5
COUNTRIES = [
    "us", "gb", "ca", "au", "de", "fr", "es", "it", "jp", "cn", "kr", "br",
    "mx", "in", "ru", "nl", "se", "no", "dk", "fi", "pl", "tr", "sa", "ae",
    "sg", "hk", "tw", "th", "id", "my", "ph", "vn", "nz", "za", "ie", "at",
    "ch", "be", "pt", "cz", "hu", "ro", "gr", "il", "ar", "cl", "co", "pe",
]


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fetch_json(url: str) -> dict:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={"Accept": "application/json", "User-Agent": "appstore-a2a-generator/1.0", "X-IE-Probe": "1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_actor() -> dict:
    payload = _fetch_json(ACTOR_API_URL)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or data.get("name") != ACTOR_NAME:
        raise RuntimeError(f"unexpected Apify Store response for {ACTOR_API_URL}")
    return data


def _current_pricing(actor: dict) -> dict:
    infos = actor.get("pricingInfos") or []
    if not infos:
        return {"model": "UNKNOWN", "events": []}
    current = infos[-1]
    events = []
    for key, event in (current.get("pricingPerEvent") or {}).get("actorChargeEvents", {}).items():
        tiered = event.get("eventTieredPricingUsd") or {}
        free_tier = tiered.get("FREE") or {}
        price = free_tier.get("tieredEventPriceUsd")
        if price is None:
            price = event.get("eventPriceUsd")
        events.append(
            {
                "key": key,
                "title": event.get("eventTitle") or key,
                "description": event.get("eventDescription") or "",
                "price_usd_free": price,
                "primary": bool(event.get("isPrimaryEvent")),
                "one_time": bool(event.get("isOneTimeEvent")),
            }
        )
    events.sort(key=lambda e: (not e["one_time"], e["key"]))
    return {"model": current.get("pricingModel") or "UNKNOWN", "events": events}


def _latest_version(actor: dict) -> str:
    latest = (actor.get("taggedBuilds") or {}).get("latest") or {}
    build = str(latest.get("buildNumber") or "").strip()
    if build and build.count(".") == 2:
        return build
    return CARD_VERSION


def _example_input(actor: dict) -> dict:
    raw = (actor.get("exampleRunInput") or {}).get("body") or "{}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        parsed = {}
    return parsed if isinstance(parsed, dict) else {}


def snapshot_from_actor(actor: dict) -> dict:
    stats = actor.get("stats") or {}
    return {
        "actor": f"{ACTOR_OWNER}/{ACTOR_NAME}",
        "actor_id": actor.get("id"),
        "name": actor.get("name"),
        "title": actor.get("title"),
        "username": actor.get("username"),
        "description": actor.get("description"),
        "categories": actor.get("categories") or [],
        "picture_url": actor.get("pictureUrl") or "",
        "store_url": ACTOR_PRODUCT_URL,
        "version": _latest_version(actor),
        "pricing": _current_pricing(actor),
        "example_input": _example_input(actor),
        "stats": {
            "total_runs": stats.get("totalRuns"),
            "total_users": stats.get("totalUsers"),
            "users_30d": stats.get("totalUsers30Days"),
        },
        "generated_at": _now(),
    }


def _input_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "appIds": {
                "type": "array",
                "items": {"type": "string", "maxLength": 300},
                "maxItems": MAX_APPS,
                "default": [DEFAULT_APP_ID],
                "description": (
                    "App Store app IDs (digits after /id in an App Store URL, for example 333903271) "
                    "or full App Store URLs. Up to 100 apps per run. When appIds is omitted and "
                    "appUrls is supplied, only appUrls is read; with both empty the Actor reads 333903271."
                ),
            },
            "appUrls": {
                "type": "array",
                "items": {"type": "string", "format": "uri", "maxLength": 500},
                "maxItems": MAX_APPS,
                "default": [],
                "description": (
                    "Full App Store URLs such as https://apps.apple.com/us/app/x/id333903271. "
                    "The app ID is extracted from each URL. Up to 100 URLs per run."
                ),
            },
            "countries": {
                "type": "array",
                "items": {"type": "string", "enum": COUNTRIES},
                "uniqueItems": True,
                "maxItems": MAX_COUNTRIES,
                "default": DEFAULT_COUNTRIES,
                "description": (
                    "Two-letter App Store storefront country codes to read (48 supported). "
                    "Defaults to us when empty."
                ),
            },
            "maxReviews": {
                "type": "integer",
                "minimum": MIN_REVIEWS,
                "maximum": MAX_REVIEWS,
                "default": DEFAULT_MAX_REVIEWS,
                "description": (
                    "Maximum reviews saved per app per country. 0 means up to 500. With minRating "
                    "or maxRating the limit counts only reviews inside the star range. Reviews "
                    "filtered out are not saved and not charged."
                ),
            },
            "sortBy": {
                "type": "string",
                "enum": SORT_BY_VALUES,
                "default": DEFAULT_SORT_BY,
                "description": (
                    "Review order: mostRecent, mostHelpful, or both (merges the newest and most "
                    "helpful lists, removes duplicates, then applies maxReviews)."
                ),
            },
            "minRating": {
                "type": "integer",
                "minimum": MIN_RATING,
                "maximum": MAX_RATING,
                "default": MIN_RATING,
                "description": "Keep only reviews with at least this many stars (1 to 5).",
            },
            "maxRating": {
                "type": "integer",
                "minimum": MIN_RATING,
                "maximum": MAX_RATING,
                "default": MAX_RATING,
                "description": "Keep only reviews with at most this many stars (1 to 5).",
            },
            "monitorMode": {
                "type": "boolean",
                "default": False,
                "description": (
                    "Scheduled new-review mode. The first run for an app and country records a "
                    "baseline and saves nothing; later runs save only reviews written since the "
                    "previous run. Seen review ids are stored in the named key-value store "
                    "appstore-reviews-monitor on the Apify account that runs the Actor."
                ),
            },
            "delaySeconds": {
                "type": "number",
                "minimum": MIN_DELAY_SECONDS,
                "maximum": MAX_DELAY_SECONDS,
                "default": DEFAULT_DELAY_SECONDS,
                "description": "Delay between requests to Apple, from 0.3 to 5 seconds.",
            },
        },
        "additionalProperties": False,
        "required": [],
    }


def _search_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "description": (
                        "One App Store review with fields review_id, app_id, app_name, author_name, "
                        "author_uri, rating, title, content, version, vote_count, vote_sum, "
                        "is_edited, country, review_date, updated_date, app_url, "
                        "average_user_rating and user_rating_count. version, vote_count, vote_sum "
                        "and author_uri are null because the App Store review API does not return them."
                    ),
                },
            },
            "runId": {"type": "string"},
            "datasetId": {"type": "string"},
            "source": {"type": "string"},
            "note": {"type": "string"},
        },
    }


def _summary_output_schema() -> dict:
    return {
        "type": "object",
        "properties": {
            "skill": {"type": "string"},
            "input": {"type": "object"},
            "count": {"type": "integer"},
            "items": {"type": "array", "items": {"type": "object"}},
            "summary": {
                "type": "object",
                "properties": {
                    "review_count": {"type": "integer"},
                    "app_count": {"type": "integer"},
                    "rated_count": {"type": "integer"},
                    "average_rating": {"type": ["number", "null"]},
                    "by_rating": {"type": "object"},
                    "with_title_count": {"type": "integer"},
                    "with_content_count": {"type": "integer"},
                    "with_author_count": {"type": "integer"},
                    "with_date_count": {"type": "integer"},
                    "by_country": {"type": "object"},
                    "by_app": {"type": "object"},
                    "earliest_review_date": {"type": ["string", "null"]},
                    "latest_review_date": {"type": ["string", "null"]},
                    "note": {"type": "string"},
                },
            },
        },
    }


def _skills() -> list[dict]:
    return [
        {
            "id": SKILL_SEARCH_ID,
            "name": "Scrape Apple App Store reviews for any iOS, iPad or macOS app across 48 storefronts",
            "description": (
                "Read public App Store customer reviews for one or more apps and return one "
                "normalized row per review. Maps directly to the Apify Actor input schema: appIds "
                "(up to 100 app IDs or App Store URLs), appUrls (up to 100 full App Store URLs), "
                "countries (up to 48 storefront codes, default us), maxReviews (0 to 2000 per app "
                "per country, default 5; 0 means up to 500), sortBy (mostRecent, mostHelpful or "
                "both), minRating and maxRating (1 to 5 star filter; filtered reviews are not saved "
                "or charged), monitorMode (only reviews written since the previous run, with a "
                "baseline first run) and delaySeconds (0.3 to 5). Rows carry review_id, app_id, "
                "app_name, author_name, rating, title, content, is_edited, country, review_date, "
                "updated_date, app_url, average_user_rating and user_rating_count."
            ),
            "tags": [
                "app-store",
                "apple",
                "ios",
                "macos",
                "app-reviews",
                "reviews",
                "ratings",
                "aso",
                "app-marketing",
                "apify",
                "review-monitor",
                "sentiment-data",
            ],
            "examples": [
                "Get App Store reviews for app 333903271 in us, maxReviews 25",
                "Scrape 100 newest reviews for app 389801252 in us and gb",
                "Find 1-star reviews for app 333903271 in gb, maxReviews 50",
                '{"appIds": ["333903271"], "countries": ["us", "gb"], "maxReviews": 100, "sortBy": "mostRecent"}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
        {
            "id": SKILL_SUMMARY_ID,
            "name": "Summarize App Store review rows by rating, country, app and date range",
            "description": (
                "Run the same App Store review search and return deterministic aggregates computed "
                "only from the returned rows: review_count, app_count, rated_count, average_rating "
                "(mean of returned review ratings, not the App Store average), by_rating counts for "
                "1 to 5 stars, title, content, author and date coverage, by_country and by_app "
                "counts, and earliest_review_date and latest_review_date. Counts are returned rows, "
                "not the app's total review count or App Store rating summary. No sentiment score "
                "is invented."
            ),
            "tags": [
                "app-store",
                "app-reviews",
                "ratings",
                "statistics",
                "review-analysis",
                "aso",
                "rating-breakdown",
                "app-marketing",
                "by-country",
                "apify",
            ],
            "examples": [
                "Summarize App Store reviews for app 333903271 in us",
                "Rating breakdown and review count by country for app 389801252 in us and gb",
                '{"skill": "appstore.review_summary", "appIds": ["333903271"], "countries": ["us"], "maxReviews": 100}',
            ],
            "inputModes": ["application/json", "text/plain"],
            "outputModes": ["application/json", "text/plain"],
        },
    ]


def build_card(snapshot: dict, base_url: str) -> dict:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    card = {
        "name": snapshot["title"],
        "description": snapshot["description"],
        "supportedInterfaces": [
            {"url": clean + A2A_PATH, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}
        ],
        "provider": {"organization": PROVIDER_ORG, "url": PROVIDER_URL},
        "version": snapshot["version"],
        "documentationUrl": snapshot["store_url"],
        "capabilities": {"streaming": False, "pushNotifications": False, "extendedAgentCard": False},
        "defaultInputModes": ["application/json", "text/plain"],
        "defaultOutputModes": ["application/json", "text/plain"],
        "skills": _skills(),
    }
    if snapshot.get("picture_url"):
        card["iconUrl"] = snapshot["picture_url"]
    return card


def build_agents(snapshot: dict, base_url: str) -> list[dict]:
    clean = (base_url or DEFAULT_BASE_URL).rstrip("/")
    input_schema = _input_schema()
    return [
        {
            "name": snapshot["title"],
            "description": snapshot["description"],
            "url": clean + A2A_PATH,
            "version": snapshot["version"],
            "capabilities": [
                {
                    "name": "search_reviews",
                    "description": (
                        "Scrape public App Store reviews for one or more apps and storefronts by "
                        "app ID or App Store URL, with star filters, sort order and optional "
                        "monitor mode for new reviews only."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _search_output_schema(),
                },
                {
                    "name": "review_summary",
                    "description": (
                        "Aggregate returned App Store review rows into review count, average "
                        "rating, star distribution, country and app counts, field coverage and "
                        "the returned date range."
                    ),
                    "input_schema": input_schema,
                    "output_schema": _summary_output_schema(),
                },
            ],
            "authentication": {"type": "none"},
            "logo_url": snapshot.get("picture_url", ""),
            "agent_card_url": clean + "/.well-known/agent-card.json",
            "documentation_url": snapshot["store_url"],
        }
    ]


def _dump(path: pathlib.Path, payload) -> None:
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _stable_snapshot(snapshot: dict) -> dict:
    data = copy.deepcopy(snapshot)
    data.pop("generated_at", None)
    data.pop("stats", None)
    return data


def _committed_base_url() -> str:
    if CARD_PATH.is_file():
        try:
            card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
            url = (card.get("supportedInterfaces") or [{}])[0].get("url") or ""
            if url.endswith(A2A_PATH):
                return url[: -len(A2A_PATH)]
        except ValueError:
            pass
    return os.environ.get("A2A_PUBLIC_URL") or DEFAULT_BASE_URL


def write_all(base_url: str | None = None) -> dict:
    base = (base_url or os.environ.get("A2A_PUBLIC_URL") or _committed_base_url()).rstrip("/")
    snapshot = snapshot_from_actor(fetch_actor())
    _dump(SNAPSHOT_PATH, snapshot)
    _dump(CARD_PATH, build_card(snapshot, base))
    _dump(AGENTS_PATH, build_agents(snapshot, base))
    return snapshot


def check(base_url: str | None = None) -> tuple[bool, str]:
    base = (base_url or _committed_base_url()).rstrip("/")
    live = snapshot_from_actor(fetch_actor())
    committed = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    agents = json.loads(AGENTS_PATH.read_text(encoding="utf-8"))

    problems = []
    if _stable_snapshot(live) != _stable_snapshot(committed):
        for key in sorted(set(_stable_snapshot(live)) | set(_stable_snapshot(committed))):
            if _stable_snapshot(live).get(key) != _stable_snapshot(committed).get(key):
                problems.append(f"snapshot field drift: {key}")
    if card != build_card(live, base):
        problems.append("agent-card.json does not match live Store metadata")
    if agents != build_agents(live, base):
        problems.append("agents.json does not match live Store metadata")
    if problems:
        return False, "FAILED: " + "; ".join(problems)
    return True, (
        f"ok: {live['title']} v{live['version']} matches the committed snapshot, "
        f"agent-card.json and agents.json (base {base})"
    )


def validate_card(card: dict) -> list[str]:
    errors = []
    for field in ("name", "description", "version"):
        if not isinstance(card.get(field), str) or not card[field].strip():
            errors.append(f"missing required field: {field}")
    interfaces = card.get("supportedInterfaces")
    if not isinstance(interfaces, list) or not interfaces:
        errors.append("supportedInterfaces must be a non-empty array")
    else:
        first = interfaces[0]
        if not isinstance(first, dict):
            errors.append("supportedInterfaces[0] must be an object")
        else:
            if not str(first.get("url", "")).startswith("https://"):
                errors.append("supportedInterfaces[0].url must be an https URL")
            if first.get("protocolBinding") != "JSONRPC":
                errors.append("supportedInterfaces[0].protocolBinding must be JSONRPC")
            if first.get("protocolVersion") != "1.0":
                errors.append("supportedInterfaces[0].protocolVersion must be 1.0")
    provider = card.get("provider")
    if not isinstance(provider, dict) or not provider.get("organization") or not provider.get("url"):
        errors.append("provider.organization and provider.url are required")
    caps = card.get("capabilities")
    if not isinstance(caps, dict) or not all(
        isinstance(caps.get(k), bool) for k in ("streaming", "pushNotifications", "extendedAgentCard")
    ):
        errors.append("capabilities must declare streaming, pushNotifications and extendedAgentCard booleans")
    for mode_field in ("defaultInputModes", "defaultOutputModes"):
        modes = card.get(mode_field)
        if not isinstance(modes, list) or not modes:
            errors.append(f"{mode_field} must be a non-empty array")
    skills = card.get("skills")
    if not isinstance(skills, list) or not skills:
        errors.append("skills must be a non-empty array")
    else:
        for idx, skill in enumerate(skills):
            if not isinstance(skill, dict):
                errors.append(f"skills[{idx}] must be an object")
                continue
            for key in ("id", "name", "description", "tags"):
                if not skill.get(key):
                    errors.append(f"skills[{idx}].{key} is required")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate A2A discovery files for App Store Reviews Scraper")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="regenerate the committed files from the live Store API")
    mode.add_argument("--check", action="store_true", help="verify the committed files match the live Store API")
    parser.add_argument(
        "--base-url", default=None, help="public deployment origin (default from agent-card.json or A2A_PUBLIC_URL)"
    )
    args = parser.parse_args(argv)

    if args.check:
        ok, message = check(args.base_url)
        print(message)
        return 0 if ok else 1

    snapshot = write_all(args.base_url)
    card = json.loads(CARD_PATH.read_text(encoding="utf-8"))
    errors = validate_card(card)
    if errors:
        print("generated card failed validation: " + "; ".join(errors))
        return 1
    print(
        f"wrote agent-card.json, agents.json and data/appstore-reviews-scraper-actor.json for "
        f"{snapshot['title']} (v{snapshot['version']}, {len(card['skills'])} skills)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
