import http.server
import json
import pathlib
import sys
import threading
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))
import generate_card  # noqa: E402
import server  # noqa: E402

PRODUCT_URL = "https://apify.com/benthepythondev/appstore-reviews-scraper"
FAILURE_APP_ID = "900000001"
EMPTY_APP_ID = "900000002"
SLOW_APP_ID = "900000003"

FIXTURE_ROWS = [
    {
        "review_id": "10456789123",
        "app_id": "333903271",
        "app_name": "X",
        "author_name": "JohnDoe123",
        "author_uri": None,
        "rating": 4,
        "title": "Great app but needs improvements",
        "content": "The app works well for basic usage. However, I wish they would add dark mode.",
        "version": None,
        "vote_count": None,
        "vote_sum": None,
        "is_edited": False,
        "country": "US",
        "review_date": "2026-06-15T17:30:00Z",
        "updated_date": "2026-06-15T17:30:00Z",
        "app_url": "https://apps.apple.com/us/app/x/id333903271",
        "average_user_rating": 4.58141,
        "user_rating_count": 11142233,
    },
    {
        "review_id": "10456789124",
        "app_id": "389801252",
        "app_name": "Instagram",
        "author_name": "ana_gb",
        "author_uri": None,
        "rating": 1,
        "title": "Crashes on launch",
        "content": "Opens then closes immediately after the update.",
        "version": None,
        "vote_count": None,
        "vote_sum": None,
        "is_edited": True,
        "country": "GB",
        "review_date": "2026-06-16T08:00:00Z",
        "updated_date": "2026-06-16T08:00:00Z",
        "app_url": "https://apps.apple.com/gb/app/instagram/id389801252",
        "average_user_rating": 4.2,
        "user_rating_count": 500000,
    },
    {
        "review_id": "10456789125",
        "app_id": "333903271",
        "app_name": "X",
        "author_name": "Anonymous",
        "author_uri": None,
        "rating": 5,
        "title": "Love it",
        "content": "",
        "version": None,
        "vote_count": None,
        "vote_sum": None,
        "is_edited": False,
        "country": "US",
        "review_date": "2026-06-17T12:00:00Z",
        "updated_date": "2026-06-17T12:00:00Z",
        "app_url": "https://apps.apple.com/us/app/x/id333903271",
        "average_user_rating": 4.58141,
        "user_rating_count": 11142233,
    },
]

NO_RESULTS_FIXTURE = [{"status": "no_results", "message": "The run finished and found no results for this input."}]

DEFAULT_INPUT = {
    "appIds": ["333903271"],
    "appUrls": [],
    "countries": ["us"],
    "maxReviews": 5,
    "sortBy": "mostRecent",
    "minRating": 1,
    "maxRating": 5,
    "monitorMode": False,
    "delaySeconds": 0.5,
}


class MockApify(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address):
        super().__init__(address, MockApifyHandler)
        self.lock = threading.Lock()
        self.actor_inputs = []
        self.runs = {}
        self.aborts = []
        self.counter = 0
        self.token = "test-token"


class MockApifyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _send(self, status, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authorized(self):
        query = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        return query.get("token", [""])[0] == self.server.token

    def do_POST(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
        app_ids = [str(a) for a in (body.get("appIds") or [])]
        if path == "/v2/acts/benthepythondev~appstore-reviews-scraper/runs":
            with self.server.lock:
                self.server.counter += 1
                run_id = f"run-{self.server.counter}"
                dataset_id = f"ds-{self.server.counter}"
                status = "RUNNING"
                message = "Saved 3 review(s)."
                empty = False
                if FAILURE_APP_ID in app_ids:
                    status = "FAILED"
                    message = "Simulated actor failure"
                elif EMPTY_APP_ID in app_ids:
                    status = "SUCCEEDED"
                    message = "Saved 0 reviews. Apple returned no usable reviews for the requested inputs."
                    empty = True
                run = {
                    "id": run_id,
                    "status": status,
                    "defaultDatasetId": dataset_id,
                    "statusMessage": message,
                    "slow": SLOW_APP_ID in app_ids,
                    "empty": empty,
                }
                self.server.runs[run_id] = run
                self.server.actor_inputs.append(body)
            return self._send(200, {"data": run})
        if path.startswith("/v2/actor-runs/") and path.endswith("/abort"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if run:
                    run["status"] = "ABORTED"
                self.server.aborts.append(run_id)
            return self._send(200, {"data": run or {}})
        return self._send(404, {"error": {"type": "record-not-found"}})

    def do_GET(self):
        if not self._authorized():
            return self._send(401, {"error": {"type": "unauthorized"}})
        path = urllib.parse.urlparse(self.path).path
        if path.startswith("/v2/actor-runs/"):
            run_id = path.split("/")[3]
            with self.server.lock:
                run = self.server.runs.get(run_id)
                if not run:
                    return self._send(404, {"error": {"type": "record-not-found"}})
                if run["status"] == "RUNNING" and not run.get("slow"):
                    run["status"] = "SUCCEEDED"
                payload = {
                    "id": run["id"],
                    "status": run["status"],
                    "defaultDatasetId": run["defaultDatasetId"],
                    "statusMessage": run["statusMessage"],
                }
            return self._send(200, {"data": payload})
        if path.startswith("/v2/datasets/") and path.endswith("/items"):
            dataset_id = path.split("/")[3]
            with self.server.lock:
                empty = any(
                    run.get("defaultDatasetId") == dataset_id and run.get("empty") for run in self.server.runs.values()
                )
            return self._send(200, NO_RESULTS_FIXTURE if empty else FIXTURE_ROWS)
        return self._send(404, {"error": {"type": "record-not-found"}})


def request(url, method="GET", payload=None, headers=None, raw=None):
    data = None
    request_headers = {"X-IE-Probe": "1"}
    if raw is not None:
        data = raw.encode("utf-8") if isinstance(raw, str) else raw
        request_headers["Content-Type"] = "application/json"
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
        request_headers["Content-Type"] = "application/json"
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=request_headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers, exc.read()


class A2AServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mock = MockApify(("127.0.0.1", 0))
        cls.mock_url = f"http://127.0.0.1:{cls.mock.server_address[1]}"
        cls.mock_thread = threading.Thread(target=cls.mock.serve_forever, daemon=True)
        cls.mock_thread.start()
        client = server.ApifyClient(
            token="test-token",
            base_url=cls.mock_url,
            actor="benthepythondev~appstore-reviews-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        cls.httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token="")
        cls.base = f"http://127.0.0.1:{cls.httpd.server_address[1]}"
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.mock.shutdown()
        cls.mock.server_close()

    def rpc(self, method, params=None, headers=None, request_id=1):
        payload = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            payload["params"] = params
        status, resp_headers, body = request(self.base + "/a2a", "POST", payload, headers)
        self.assertEqual(status, 200)
        return json.loads(body.decode("utf-8"))

    def message(self, data=None, text=None, context_id=None, task_id=None):
        parts = []
        if data is not None:
            parts.append({"data": data, "mediaType": "application/json"})
        if text is not None:
            parts.append({"text": text, "mediaType": "text/plain"})
        message = {"messageId": "msg-" + str(time.time_ns()), "role": "ROLE_USER", "parts": parts}
        if context_id:
            message["contextId"] = context_id
        if task_id:
            message["taskId"] = task_id
        return message

    def last_actor_input(self):
        with self.mock.lock:
            return self.mock.actor_inputs[-1]

    # ---- discovery files -------------------------------------------------------------------------------------------

    def test_card_is_valid_a2a_v1(self):
        status, headers, body = request(self.base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "*")
        self.assertIn("max-age=3600", headers.get("Cache-Control", ""))
        self.assertTrue(headers.get("ETag"))
        card = json.loads(body)
        committed = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(committed), [])
        self.assertEqual(card["supportedInterfaces"][0]["url"], self.base + "/a2a")
        self.assertEqual(card["skills"], committed["skills"])
        self.assertEqual(card["provider"], committed["provider"])
        self.assertEqual(card["capabilities"], committed["capabilities"])
        self.assertEqual(card["documentationUrl"], PRODUCT_URL)
        self.assertEqual(
            card["provider"], {"organization": "benthepythondev", "url": "https://apify.com/benthepythondev"}
        )
        self.assertEqual(len(card["skills"]), 2)
        self.assertEqual(
            {s["id"] for s in card["skills"]},
            {"appstore.search_reviews", "appstore.review_summary"},
        )
        etag = headers["ETag"]
        status2, headers2, body2 = request(
            self.base + "/.well-known/agent-card.json", headers={"If-None-Match": etag}
        )
        self.assertEqual(status2, 304)
        self.assertEqual(body2, b"")

    def test_card_uses_configured_public_url(self):
        card = self.httpd.a2a.card_for("https://agent.example.org")
        self.assertEqual(card["supportedInterfaces"][0]["url"], "https://agent.example.org/a2a")
        catalog = self.httpd.a2a.agents_for("https://agent.example.org")
        self.assertEqual(catalog[0]["url"], "https://agent.example.org/a2a")
        self.assertEqual(catalog[0]["agent_card_url"], "https://agent.example.org/.well-known/agent-card.json")

    def test_agents_catalog_is_valid_array(self):
        status, _, body = request(self.base + "/.well-known/agents.json")
        self.assertEqual(status, 200)
        catalog = json.loads(body)
        self.assertIsInstance(catalog, list)
        self.assertEqual(len(catalog), 1)
        agent = catalog[0]
        for key in ("name", "description", "url", "version", "capabilities", "authentication"):
            self.assertIn(key, agent)
        self.assertEqual(agent["url"], self.base + "/a2a")
        self.assertEqual([c["name"] for c in agent["capabilities"]], ["search_reviews", "review_summary"])
        for cap in agent["capabilities"]:
            self.assertEqual(cap["input_schema"]["type"], "object")
            props = cap["input_schema"]["properties"]
            self.assertEqual(props["appIds"]["type"], "array")
            self.assertEqual(props["appIds"]["maxItems"], generate_card.MAX_APPS)
            self.assertEqual(props["appIds"]["default"], [generate_card.DEFAULT_APP_ID])
            self.assertEqual(props["appUrls"]["type"], "array")
            self.assertEqual(props["appUrls"]["default"], [])
            self.assertEqual(props["countries"]["items"]["enum"], generate_card.COUNTRIES)
            self.assertEqual(props["countries"]["default"], ["us"])
            self.assertEqual(props["maxReviews"]["type"], "integer")
            self.assertEqual(props["maxReviews"]["minimum"], generate_card.MIN_REVIEWS)
            self.assertEqual(props["maxReviews"]["maximum"], generate_card.MAX_REVIEWS)
            self.assertEqual(props["maxReviews"]["default"], generate_card.DEFAULT_MAX_REVIEWS)
            self.assertEqual(props["sortBy"]["enum"], generate_card.SORT_BY_VALUES)
            self.assertEqual(props["sortBy"]["default"], generate_card.DEFAULT_SORT_BY)
            self.assertEqual(props["minRating"]["default"], generate_card.MIN_RATING)
            self.assertEqual(props["maxRating"]["default"], generate_card.MAX_RATING)
            self.assertEqual(props["monitorMode"]["default"], False)
            self.assertEqual(props["delaySeconds"]["minimum"], generate_card.MIN_DELAY_SECONDS)
            self.assertEqual(props["delaySeconds"]["maximum"], generate_card.MAX_DELAY_SECONDS)
            self.assertEqual(props["delaySeconds"]["default"], generate_card.DEFAULT_DELAY_SECONDS)
            self.assertEqual(cap["input_schema"]["required"], [])
            self.assertFalse(cap["input_schema"]["additionalProperties"])

    def test_health_index_aliases_and_404(self):
        status, _, body = request(self.base + "/health")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "healthy")
        status, _, body = request(self.base + "/")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["product_url"], PRODUCT_URL)
        status, _, _ = request(self.base + "/agent-card.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/agents.json")
        self.assertEqual(status, 200)
        status, _, _ = request(self.base + "/does-not-exist")
        self.assertEqual(status, 404)
        status, _, _ = request(self.base + "/a2a")
        self.assertEqual(status, 405)
        status, _, _ = request(self.base + "/", "OPTIONS")
        self.assertEqual(status, 204)

    def test_committed_files_match_snapshot(self):
        snapshot = json.loads(
            (ROOT / "data" / "appstore-reviews-scraper-actor.json").read_text(encoding="utf-8")
        )
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        agents = json.loads((ROOT / "agents.json").read_text(encoding="utf-8"))
        base = card["supportedInterfaces"][0]["url"][: -len("/a2a")]
        self.assertEqual(card, generate_card.build_card(snapshot, base))
        self.assertEqual(agents, generate_card.build_agents(snapshot, base))
        self.assertEqual(card["name"], snapshot["title"])
        self.assertEqual(card["description"], snapshot["description"])
        self.assertEqual(card["version"], snapshot["version"])
        self.assertEqual(card["iconUrl"], snapshot["picture_url"])
        self.assertEqual(snapshot["actor"], "benthepythondev/appstore-reviews-scraper")
        self.assertEqual(snapshot["store_url"], PRODUCT_URL)
        self.assertEqual(
            snapshot["example_input"],
            {
                "appIds": ["333903271"],
                "countries": ["us"],
                "maxReviews": 3,
                "sortBy": "mostRecent",
                "delaySeconds": 0.5,
            },
        )
        self.assertEqual(snapshot["pricing"]["model"], "PAY_PER_EVENT")
        self.assertEqual(
            [e["key"] for e in snapshot["pricing"]["events"]],
            ["apify-actor-start", "apify-default-dataset-item"],
        )
        self.assertEqual(snapshot["pricing"]["events"][1]["price_usd_free"], 0.002)
        self.assertEqual(snapshot["pricing"]["events"][0]["price_usd_free"], 0.00005)

    def test_prose_and_catalog_policy(self):
        snapshot = json.loads(
            (ROOT / "data" / "appstore-reviews-scraper-actor.json").read_text(encoding="utf-8")
        )
        for name in ("README.md", "llms.txt"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("\u2014", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("github.io", text, name)
        for name in ("agent-card.json", "agents.json"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertNotIn("github.io", text, name)
            self.assertNotIn("\u2013", text, name)
            self.assertNotIn("\u2014", text.replace(snapshot["title"], ""), name)
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn(PRODUCT_URL, readme)
        policy_files = ("README.md", "llms.txt", "agent-card.json", "agents.json")
        for name in policy_files:
            lowered = (ROOT / name).read_text(encoding="utf-8").lower()
            for forbidden in (
                "gumroad.com",
                "rapidapi.com",
                "api.market",
                "mcpize",
                "zyla",
                "apilayer",
                "apihub",
                "listingrail",
                "whop.com",
                "stripe.com",
                "paddle.com",
                "lemonsqueezy",
                "paypal",
            ):
                self.assertNotIn(forbidden, lowered, f"{forbidden} in {name}")

    # ---- JSON-RPC core ---------------------------------------------------------------------------------------------

    def test_send_message_search_completed(self):
        app_url = "https://apps.apple.com/gb/app/instagram/id389801252"
        data = {
            "appIds": ["333903271", "389801252"],
            "appUrls": [app_url],
            "countries": ["GB", "us"],
            "maxReviews": 25,
            "sortBy": "both",
            "minRating": 2,
            "maxRating": 3,
            "monitorMode": True,
            "delaySeconds": 1.0,
        }
        response = self.rpc("SendMessage", {"message": self.message(data=data)})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        self.assertEqual(len(task["artifacts"]), 1)
        artifact = task["artifacts"][0]
        payload = artifact["parts"][0]["data"]
        self.assertEqual(payload["skill"], "appstore.search_reviews")
        self.assertEqual(payload["count"], len(FIXTURE_ROWS))
        self.assertEqual(payload["items"], FIXTURE_ROWS)
        self.assertEqual(payload["source"], PRODUCT_URL)
        expected_input = {
            "appIds": ["333903271", "389801252"],
            "appUrls": [app_url],
            "countries": ["gb", "us"],
            "maxReviews": 25,
            "sortBy": "both",
            "minRating": 2,
            "maxRating": 3,
            "monitorMode": True,
            "delaySeconds": 1.0,
        }
        self.assertEqual(payload["input"], expected_input)
        self.assertIn(PRODUCT_URL, artifact["parts"][1]["text"])
        self.assertEqual([m["role"] for m in task["history"]], ["ROLE_USER", "ROLE_AGENT"])
        self.assertEqual(task["status"]["message"]["role"], "ROLE_AGENT")
        self.assertEqual(self.last_actor_input(), expected_input)

    def test_send_message_text_intent(self):
        response = self.rpc(
            "SendMessage", {"message": self.message(text="Get App Store reviews for app 333903271 in us, maxReviews 25")}
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "appstore.search_reviews")
        expected = dict(DEFAULT_INPUT)
        expected["maxReviews"] = 25
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Scrape 100 newest reviews for app 389801252 in us and gb")},
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected["appIds"] = ["389801252"]
        expected["countries"] = ["us", "gb"]
        expected["maxReviews"] = 100
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Find 1-star reviews for app 333903271 in gb, maxReviews 50")},
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected["countries"] = ["gb"]
        expected["maxReviews"] = 50
        expected["minRating"] = 1
        expected["maxRating"] = 1
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage", {"message": self.message(text="Monitor new reviews for app 333903271 in us")}
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected["monitorMode"] = True
        self.assertEqual(self.last_actor_input(), expected)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Get most helpful reviews for app 389801252 in ca")},
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected["appIds"] = ["389801252"]
        expected["countries"] = ["ca"]
        expected["sortBy"] = "mostHelpful"
        self.assertEqual(self.last_actor_input(), expected)

        app_url = "https://apps.apple.com/us/app/x/id333903271"
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text=f"Fetch reviews from {app_url}, maxReviews 7")},
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected["appIds"] = []
        expected["appUrls"] = [app_url]
        expected["maxReviews"] = 7
        self.assertEqual(self.last_actor_input(), expected)

    def test_send_message_default_input(self):
        response = self.rpc("SendMessage", {"message": self.message(data={})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "appstore.search_reviews")
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

        response = self.rpc("SendMessage", {"message": self.message(text="List App Store reviews")})
        self.assertNotIn("error", response)
        self.assertEqual(self.last_actor_input(), DEFAULT_INPUT)

    def test_send_message_summary_skill(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={
                        "skill": "appstore.review_summary",
                        "appIds": ["333903271", "389801252"],
                        "countries": ["us", "gb"],
                        "maxReviews": 25,
                    }
                )
            },
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        summary = payload["summary"]
        self.assertEqual(summary["review_count"], 3)
        self.assertEqual(summary["app_count"], 2)
        self.assertEqual(summary["rated_count"], 3)
        self.assertEqual(summary["average_rating"], 3.33)
        self.assertEqual(summary["by_rating"], {"1": 1, "4": 1, "5": 1})
        self.assertEqual(summary["with_title_count"], 3)
        self.assertEqual(summary["with_content_count"], 2)
        self.assertEqual(summary["with_author_count"], 3)
        self.assertEqual(summary["with_date_count"], 3)
        self.assertEqual(summary["by_country"], {"US": 2, "GB": 1})
        self.assertEqual(summary["by_app"], {"X": 2, "Instagram": 1})
        self.assertEqual(summary["earliest_review_date"], "2026-06-15T17:30:00Z")
        self.assertEqual(summary["latest_review_date"], "2026-06-17T12:00:00Z")
        self.assertIn("returned rows", summary["note"])
        self.assertIn("personal data under GDPR", summary["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("Average returned review rating: 3.33", text)
        self.assertIn("By country: US (2), GB (1)", text)
        self.assertIn("Counts are returned rows", text)
        self.assertIn(PRODUCT_URL, text)

    def test_send_message_summary_from_text(self):
        response = self.rpc(
            "SendMessage",
            {"message": self.message(text="Summarize App Store reviews for app 389801252 in gb")},
        )
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "appstore.review_summary")
        self.assertEqual(self.last_actor_input()["appIds"], ["389801252"])
        self.assertEqual(self.last_actor_input()["countries"], ["gb"])

        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    text="Rating breakdown and review count by country for app 333903271 in us and gb"
                )
            },
        )
        self.assertNotIn("error", response)
        payload = response["result"]["task"]["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["skill"], "appstore.review_summary")
        self.assertEqual(self.last_actor_input()["countries"], ["us", "gb"])

    def test_accepts_wrapped_input_and_arguments(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"skill": "appstore.search_reviews", "input": {"appIds": ["389801252"], "maxReviews": 7}}
                )
            },
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected["appIds"] = ["389801252"]
        expected["maxReviews"] = 7
        self.assertEqual(self.last_actor_input(), expected)

        app_url = "https://apps.apple.com/us/app/x/id333903271"
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(
                    data={"arguments": {"appUrls": [app_url], "maxReviews": "25"}}
                )
            },
        )
        self.assertNotIn("error", response)
        expected = dict(DEFAULT_INPUT)
        expected["appIds"] = []
        expected["appUrls"] = [app_url]
        expected["maxReviews"] = 25
        self.assertEqual(self.last_actor_input(), expected)

    def test_invalid_params_errors(self):
        cases = [
            {"maxReviews": -1},
            {"maxReviews": 2001},
            {"maxReviews": True},
            {"maxReviews": 3.5},
            {"maxReviews": "abc"},
            {"appIds": ["abc"]},
            {"appIds": [123]},
            {"appIds": ["333903271"] * 101},
            {"appIds": ["x" * 301]},
            {"appUrls": ["https://example.com/app/id333903271"]},
            {"appUrls": ["ftp://apps.apple.com/us/app/x/id333903271"]},
            {"appUrls": ["https://apps.apple.com/us/app/x"]},
            {"appUrls": [123]},
            {"countries": ["xx"]},
            {"countries": ["us"] * 49},
            {"countries": [123]},
            {"sortBy": "newest"},
            {"sortBy": 5},
            {"minRating": 0},
            {"minRating": 6},
            {"minRating": True},
            {"maxRating": 0},
            {"maxRating": 6},
            {"minRating": "1.5"},
            {"monitorMode": "yes"},
            {"monitorMode": 1},
            {"delaySeconds": 0.2},
            {"delaySeconds": 5.1},
            {"delaySeconds": True},
            {"delaySeconds": "0.5"},
            {"appIds": ["333903271"], "unknown": 1},
            {"appIds": ["333903271"], "skill": "appstore.nope"},
        ]
        for data in cases:
            response = self.rpc("SendMessage", {"message": self.message(data=data)})
            self.assertEqual(response["error"]["code"], -32602, data)
            self.assertEqual(response["error"]["data"][0]["reason"], "INVALID_PARAMS")

    def test_invalid_message_shapes(self):
        response = self.rpc("SendMessage", {})
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc(
            "SendMessage", {"message": {"messageId": "m1", "role": "ROLE_AGENT", "parts": [{"text": "hi"}]}}
        )
        self.assertEqual(response["error"]["code"], -32602)
        response = self.rpc("SendMessage", {"message": {"messageId": "m2", "role": "ROLE_USER", "parts": []}})
        self.assertEqual(response["error"]["code"], -32602)

    def test_task_lifecycle_and_listing(self):
        context_id = "ctx-lifecycle-1"
        sent = self.rpc(
            "SendMessage",
            {"message": self.message(data={"appIds": ["333903271"], "maxReviews": 3}, context_id=context_id)},
        )
        task = sent["result"]["task"]
        task_id = task["id"]
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["id"], task_id)
        self.assertEqual(got["result"]["contextId"], context_id)
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_COMPLETED")
        listed = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 10, "includeArtifacts": False})
        result = listed["result"]
        self.assertEqual(result["totalSize"], 1)
        self.assertEqual(result["tasks"][0]["id"], task_id)
        self.assertNotIn("artifacts", result["tasks"][0])
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_COMPLETED"})
        self.assertEqual(filtered["result"]["totalSize"], 1)
        filtered = self.rpc("ListTasks", {"contextId": context_id, "status": "TASK_STATE_FAILED"})
        self.assertEqual(filtered["result"]["totalSize"], 0)

    def test_get_and_cancel_unknown_and_terminal(self):
        missing = self.rpc("GetTask", {"id": "nope"})
        self.assertEqual(missing["error"]["code"], -32001)
        self.assertEqual(missing["error"]["data"][0]["reason"], "TASK_NOT_FOUND")
        cancel_missing = self.rpc("CancelTask", {"id": "nope"})
        self.assertEqual(cancel_missing["error"]["code"], -32001)
        sent = self.rpc(
            "SendMessage", {"message": self.message(data={"appIds": ["333903271"], "maxReviews": 3})}
        )
        task_id = sent["result"]["task"]["id"]
        cancel_done = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(cancel_done["error"]["code"], -32002)
        self.assertEqual(cancel_done["error"]["data"][0]["reason"], "TASK_NOT_CANCELABLE")

    def test_unknown_method_and_unsupported_capabilities(self):
        response = self.rpc("NopeMethod", {})
        self.assertEqual(response["error"]["code"], -32601)
        for method in ("SendStreamingMessage", "SubscribeToTask", "GetExtendedAgentCard"):
            response = self.rpc(method, {})
            self.assertEqual(response["error"]["code"], -32004, method)
            self.assertEqual(response["error"]["data"][0]["reason"], "UNSUPPORTED_OPERATION")
        response = self.rpc("CreateTaskPushNotificationConfig", {})
        self.assertEqual(response["error"]["code"], -32003)

    def test_version_header(self):
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "0.3"})
        self.assertEqual(response["error"]["code"], -32009)
        response = self.rpc("ListTasks", {}, headers={"A2A-Version": "1.0"})
        self.assertNotIn("error", response)

    def test_return_immediately_and_cancel(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"appIds": [SLOW_APP_ID], "maxReviews": 3}),
                "configuration": {"returnImmediately": True},
            },
        )
        task = response["result"]["task"]
        task_id = task["id"]
        self.assertIn(task["status"]["state"], ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"))
        deadline = time.time() + 3
        while time.time() < deadline:
            with self.mock.lock:
                if self.mock.actor_inputs and SLOW_APP_ID in (self.mock.actor_inputs[-1].get("appIds") or []):
                    break
            time.sleep(0.01)
        canceled = self.rpc("CancelTask", {"id": task_id})
        self.assertEqual(canceled["result"]["status"]["state"], "TASK_STATE_CANCELED")
        deadline = time.time() + 3
        while time.time() < deadline and not self.mock.aborts:
            time.sleep(0.01)
        self.assertTrue(self.mock.aborts)
        got = self.rpc("GetTask", {"id": task_id})
        self.assertEqual(got["result"]["status"]["state"], "TASK_STATE_CANCELED")

    def test_return_immediately_completes(self):
        response = self.rpc(
            "SendMessage",
            {
                "message": self.message(data={"appIds": ["333903271"], "maxReviews": 4}),
                "configuration": {"returnImmediately": True},
            },
        )
        task_id = response["result"]["task"]["id"]
        deadline = time.time() + 3
        state = None
        got = None
        while time.time() < deadline:
            got = self.rpc("GetTask", {"id": task_id})
            state = got["result"]["status"]["state"]
            if state in ("TASK_STATE_COMPLETED", "TASK_STATE_FAILED"):
                break
            time.sleep(0.02)
        self.assertEqual(state, "TASK_STATE_COMPLETED")
        self.assertEqual(got["result"]["artifacts"][0]["parts"][0]["data"]["count"], len(FIXTURE_ROWS))

    def test_actor_failure_becomes_failed_task(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"appIds": [FAILURE_APP_ID]})})
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("FAILED", task["status"]["message"]["parts"][0]["text"])
        self.assertEqual(task["artifacts"], [])

    def test_empty_actor_run_completes_with_zero_rows(self):
        response = self.rpc("SendMessage", {"message": self.message(data={"appIds": [EMPTY_APP_ID]})})
        self.assertNotIn("error", response)
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["count"], 0)
        self.assertEqual(payload["items"], [])
        self.assertTrue(payload["runId"])
        self.assertIn("no usable reviews", payload["note"])
        text = task["artifacts"][0]["parts"][1]["text"]
        self.assertIn("no review rows", text)
        self.assertIn(PRODUCT_URL, text)

        response = self.rpc(
            "SendMessage",
            {"message": self.message(data={"skill": "appstore.review_summary", "appIds": [EMPTY_APP_ID]})},
        )
        task = response["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_COMPLETED")
        payload = task["artifacts"][0]["parts"][0]["data"]
        self.assertEqual(payload["summary"]["review_count"], 0)
        self.assertEqual(payload["items"], [])

    def test_json_rpc_protocol_errors(self):
        status, _, body = request(self.base + "/a2a", "POST", raw="{not json")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32700)
        status, _, body = request(self.base + "/a2a", "POST", {"jsonrpc": "1.0", "id": 1, "method": "ListTasks"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["error"]["code"], -32600)
        status, _, body = request(self.base + "/a2a", "POST", [])
        self.assertEqual(json.loads(body)["error"]["code"], -32600)

    def test_batch_requests(self):
        batch = [
            {"jsonrpc": "2.0", "id": 1, "method": "ListTasks", "params": {"pageSize": 5}},
            {"jsonrpc": "2.0", "id": 2, "method": "GetTask", "params": {"id": "missing"}},
        ]
        status, _, body = request(self.base + "/a2a", "POST", batch)
        self.assertEqual(status, 200)
        results = json.loads(body)
        self.assertEqual(len(results), 2)
        self.assertIn("result", results[0])
        self.assertEqual(results[1]["error"]["code"], -32001)

    def test_notification_returns_no_content(self):
        status, _, body = request(
            self.base + "/a2a",
            "POST",
            {"jsonrpc": "2.0", "method": "ListTasks", "params": {}},
        )
        self.assertEqual(status, 204)
        self.assertEqual(body, b"")

    def test_task_history_length_and_pagination(self):
        context_id = "ctx-page-1"
        ids = []
        for idx in range(3):
            sent = self.rpc(
                "SendMessage",
                {
                    "message": self.message(
                        data={"appIds": ["333903271"], "maxReviews": idx + 1}, context_id=context_id
                    )
                },
            )
            ids.append(sent["result"]["task"]["id"])
        page1 = self.rpc("ListTasks", {"contextId": context_id, "pageSize": 2})
        self.assertEqual(len(page1["result"]["tasks"]), 2)
        self.assertEqual(page1["result"]["totalSize"], 3)
        self.assertTrue(page1["result"]["nextPageToken"])
        page2 = self.rpc(
            "ListTasks", {"contextId": context_id, "pageSize": 2, "pageToken": page1["result"]["nextPageToken"]}
        )
        self.assertEqual(len(page2["result"]["tasks"]), 1)
        self.assertEqual(page2["result"]["nextPageToken"], "")
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 1})
        self.assertEqual(len(got["result"]["history"]), 1)
        got = self.rpc("GetTask", {"id": ids[0], "historyLength": 0})
        self.assertNotIn("history", got["result"])


class AuthAndConfigTests(unittest.TestCase):
    def setUp(self):
        self.mock = MockApify(("127.0.0.1", 0))
        self.mock_thread = threading.Thread(target=self.mock.serve_forever, daemon=True)
        self.mock_thread.start()
        self.mock_url = f"http://127.0.0.1:{self.mock.server_address[1]}"
        self.httpds = []

    def tearDown(self):
        for httpd in self.httpds:
            httpd.shutdown()
            httpd.server_close()
        self.mock.shutdown()
        self.mock.server_close()

    def make_server(self, token="test-token", bearer_token=""):
        client = server.ApifyClient(
            token=token,
            base_url=self.mock_url,
            actor="benthepythondev~appstore-reviews-scraper",
            timeout=5,
            poll_interval=0.01,
        )
        httpd = server.create_server("127.0.0.1", 0, client=client, public_url="", bearer_token=bearer_token)
        self.httpds.append(httpd)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        return httpd, f"http://127.0.0.1:{httpd.server_address[1]}"

    def test_bearer_token_protects_rpc_and_card_declares_scheme(self):
        httpd, base = self.make_server(bearer_token="s3cret")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"appIds": ["333903271"], "maxReviews": 3}}]}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        status, _, _ = request(base + "/a2a", "POST", payload)
        self.assertEqual(status, 401)
        status, _, _ = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer wrong"})
        self.assertEqual(status, 401)
        status, _, body = request(base + "/a2a", "POST", payload, {"Authorization": "Bearer s3cret"})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["result"]["task"]["status"]["state"], "TASK_STATE_COMPLETED")
        status, _, card_body = request(base + "/.well-known/agent-card.json")
        self.assertEqual(status, 200)
        card = json.loads(card_body)
        self.assertIn("bearerAuth", card["securitySchemes"])
        self.assertEqual(card["securitySchemes"]["bearerAuth"]["httpAuthSecurityScheme"]["scheme"], "Bearer")
        self.assertEqual(card["securityRequirements"], [{"schemes": {"bearerAuth": {"list": []}}}])

    def test_missing_apify_token_fails_task_with_actionable_message(self):
        _, base = self.make_server(token="")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"appIds": ["333903271"], "maxReviews": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("APIFY_TOKEN", task["status"]["message"]["parts"][0]["text"])

    def test_bad_apify_token_is_failed_not_crash(self):
        _, base = self.make_server(token="wrong-token")
        message = {"messageId": "m1", "role": "ROLE_USER", "parts": [{"data": {"appIds": ["333903271"], "maxReviews": 3}}]}
        status, _, body = request(
            base + "/a2a", "POST", {"jsonrpc": "2.0", "id": 1, "method": "SendMessage", "params": {"message": message}}
        )
        self.assertEqual(status, 200)
        task = json.loads(body)["result"]["task"]
        self.assertEqual(task["status"]["state"], "TASK_STATE_FAILED")
        self.assertIn("401", task["status"]["message"]["parts"][0]["text"])


class HelperTests(unittest.TestCase):
    def test_build_actor_input_defaults_and_validation(self):
        self.assertEqual(server.build_actor_input({}), DEFAULT_INPUT)
        self.assertEqual(
            server.build_actor_input(
                {
                    "appIds": ["https://apps.apple.com/us/app/x/id333903271", "333903271"],
                    "countries": ["US", "gb", "us"],
                    "maxReviews": "25",
                    "sortBy": "both",
                    "minRating": 5,
                    "maxRating": 2,
                    "monitorMode": True,
                    "delaySeconds": 1,
                }
            ),
            {
                "appIds": ["333903271"],
                "appUrls": [],
                "countries": ["us", "gb"],
                "maxReviews": 25,
                "sortBy": "both",
                "minRating": 2,
                "maxRating": 5,
                "monitorMode": True,
                "delaySeconds": 1.0,
            },
        )
        app_url = "https://apps.apple.com/gb/app/instagram/id389801252"
        self.assertEqual(
            server.build_actor_input({"appUrls": [app_url]}),
            {
                "appIds": [],
                "appUrls": [app_url],
                "countries": ["us"],
                "maxReviews": 5,
                "sortBy": "mostRecent",
                "minRating": 1,
                "maxRating": 5,
                "monitorMode": False,
                "delaySeconds": 0.5,
            },
        )
        self.assertEqual(
            server.build_actor_input(
                {
                    "appIds": None,
                    "appUrls": None,
                    "countries": None,
                    "maxReviews": None,
                    "sortBy": None,
                    "minRating": None,
                    "maxRating": None,
                    "monitorMode": None,
                    "delaySeconds": None,
                }
            ),
            DEFAULT_INPUT,
        )
        self.assertEqual(server.build_actor_input({"appIds": "389801252"})["appIds"], ["389801252"])
        self.assertEqual(server.build_actor_input({"countries": "GB"})["countries"], ["gb"])
        for bad in (
            {"maxReviews": -1},
            {"maxReviews": 2001},
            {"maxReviews": True},
            {"maxReviews": 3.5},
            {"maxReviews": "abc"},
            {"appIds": ["abc"]},
            {"appIds": [123]},
            {"appIds": ["333903271"] * 101},
            {"appIds": ["x" * 301]},
            {"appUrls": ["https://example.com/app/id333903271"]},
            {"appUrls": ["ftp://apps.apple.com/us/app/x/id333903271"]},
            {"appUrls": ["https://apps.apple.com/us/app/x"]},
            {"appUrls": [123]},
            {"countries": ["xx"]},
            {"countries": ["us"] * 49},
            {"countries": [123]},
            {"sortBy": "newest"},
            {"sortBy": 5},
            {"minRating": 0},
            {"minRating": 6},
            {"minRating": True},
            {"maxRating": 0},
            {"maxRating": 6},
            {"minRating": "1.5"},
            {"monitorMode": "yes"},
            {"monitorMode": 1},
            {"delaySeconds": 0.2},
            {"delaySeconds": 5.1},
            {"delaySeconds": True},
            {"delaySeconds": "0.5"},
            {"appIds": ["333903271"], "unknown": 1},
        ):
            with self.assertRaises(server.InvalidParams):
                server.build_actor_input(bad)

    def test_parse_text_extracts_terms_and_limits(self):
        self.assertEqual(
            server._parse_text("Get App Store reviews for app 333903271 in us, maxReviews 25"),
            {"appIds": ["333903271"], "countries": ["us"], "maxReviews": 25},
        )
        self.assertEqual(
            server._parse_text("Scrape 100 newest reviews for app 389801252 in us and gb"),
            {
                "appIds": ["389801252"],
                "countries": ["us", "gb"],
                "maxReviews": 100,
                "sortBy": "mostRecent",
            },
        )
        self.assertEqual(
            server._parse_text("Find 1-star reviews for app 333903271 in gb, maxReviews 50"),
            {
                "appIds": ["333903271"],
                "countries": ["gb"],
                "maxReviews": 50,
                "minRating": 1,
                "maxRating": 1,
            },
        )
        self.assertEqual(
            server._parse_text("Monitor new reviews for app 333903271 in us"),
            {"appIds": ["333903271"], "countries": ["us"], "monitorMode": True},
        )
        self.assertEqual(
            server._parse_text("Get most helpful reviews for app 389801252 in ca"),
            {"appIds": ["389801252"], "countries": ["ca"], "sortBy": "mostHelpful"},
        )
        self.assertEqual(
            server._parse_text("Fetch reviews from https://apps.apple.com/us/app/x/id333903271, maxReviews 7"),
            {"appUrls": ["https://apps.apple.com/us/app/x/id333903271"], "maxReviews": 7},
        )
        self.assertEqual(
            server._parse_text("Get at least 4 stars for app 333903271 in the uk"),
            {"appIds": ["333903271"], "countries": ["gb"], "minRating": 4},
        )
        self.assertEqual(
            server._parse_text("Scrape 2 to 3 star reviews for app 333903271, delaySeconds 1.5"),
            {"appIds": ["333903271"], "minRating": 2, "maxRating": 3, "delaySeconds": 1.5},
        )
        self.assertEqual(server._parse_text("List App Store reviews"), {})

    def test_wants_summary(self):
        self.assertTrue(server._wants_summary("Summarize App Store reviews for app 333903271"))
        self.assertTrue(server._wants_summary("Rating breakdown by country"))
        self.assertTrue(server._wants_summary("What is the star distribution?"))
        self.assertTrue(server._wants_summary("How many reviews for this app?"))
        self.assertFalse(server._wants_summary("Get App Store reviews for app 333903271"))
        self.assertFalse(server._wants_summary("Find 1-star reviews for app 389801252"))

    def test_summarize_reviews_handles_empty_and_malformed_rows(self):
        summary = server.summarize_reviews([{"status": "no_results", "message": "no rows"}])
        self.assertEqual(summary["review_count"], 0)
        self.assertEqual(summary["app_count"], 0)
        self.assertEqual(summary["rated_count"], 0)
        self.assertIsNone(summary["average_rating"])
        self.assertEqual(summary["by_rating"], {})
        self.assertEqual(summary["with_title_count"], 0)
        self.assertEqual(summary["with_content_count"], 0)
        self.assertEqual(summary["with_author_count"], 0)
        self.assertEqual(summary["with_date_count"], 0)
        self.assertEqual(summary["by_country"], {})
        self.assertEqual(summary["by_app"], {})
        self.assertIsNone(summary["earliest_review_date"])
        self.assertIsNone(summary["latest_review_date"])

        summary = server.summarize_reviews(
            [
                "not a row",
                {"status": "no_results", "message": "x"},
                {
                    "app_id": "333903271",
                    "country": " us ",
                    "rating": 4,
                    "title": "T",
                    "content": "C",
                    "author_name": "A",
                    "review_date": "2026-06-15T17:30:00Z",
                },
                {
                    "app_id": "389801252",
                    "app_name": " Insta ",
                    "country": "gb",
                    "rating": 1,
                    "title": "",
                    "content": "",
                    "author_name": "",
                    "review_date": "not-a-date",
                },
                {"app_id": "333903271", "rating": "5", "title": "Five"},
            ]
        )
        self.assertEqual(summary["review_count"], 3)
        self.assertEqual(summary["app_count"], 2)
        self.assertEqual(summary["rated_count"], 3)
        self.assertEqual(summary["average_rating"], 3.33)
        self.assertEqual(summary["by_rating"], {"1": 1, "4": 1, "5": 1})
        self.assertEqual(summary["with_title_count"], 2)
        self.assertEqual(summary["with_content_count"], 1)
        self.assertEqual(summary["with_author_count"], 1)
        self.assertEqual(summary["with_date_count"], 2)
        self.assertEqual(summary["by_country"], {"US": 1, "GB": 1, "unknown": 1})
        self.assertEqual(summary["by_app"], {"333903271": 2, "Insta": 1})
        self.assertEqual(summary["earliest_review_date"], "2026-06-15T17:30:00Z")
        self.assertEqual(summary["latest_review_date"], "2026-06-15T17:30:00Z")

    def test_review_rows_drops_markers_and_empty_rows(self):
        rows = server._review_rows(
            [
                {"status": "no_results", "message": "x"},
                "bad",
                {"review_id": "1"},
                {"title": "A"},
                {"rating": 4},
                {"rating": 9},
                {"title": "  ", "content": "  "},
            ]
        )
        self.assertEqual(len(rows), 3)

    def test_validate_card(self):
        card = json.loads((ROOT / "agent-card.json").read_text(encoding="utf-8"))
        self.assertEqual(generate_card.validate_card(card), [])
        broken = json.loads(json.dumps(card))
        broken["supportedInterfaces"][0]["protocolBinding"] = "REST"
        broken["skills"] = []
        errors = generate_card.validate_card(broken)
        self.assertTrue(any("protocolBinding" in e for e in errors))
        self.assertTrue(any("skills" in e for e in errors))


if __name__ == "__main__":
    unittest.main()
