"""Tests for the ZIP option, the Records mode (NGSI-LD) and the Map features mode (OGC).

The mock platform follows the platform's own API Explorer descriptions
(https://platform.iudx.io/documents/ngsi-ld.yaml, ogc.yaml, file.yaml):

  GET  /dataplane/ngsi-ld/v2/entities/{id}?page&size              Get All data with pagination
  POST /dataplane/ngsi-ld/v2/entities/{id}/search?page&size       Query for data between a given dates
  POST /dataplane/ngsi-ld/v1/temporal/entityOperations/query      Complex Query with filter (under 20 days, ?limit&offset)
  GET  /geoserver/collections/{id}/items?limit&bbox&bbox-crs      OGC Features
  GET  /v1/databanks/{id}/download                                ZIP Download entire Dataset
  POST /controlplane/iudx/v2/cat/search?page&size                 Dataset search ("Discovery")
  GET  /controlplane/iudx/v2/cat/item?id                          One dataset's catalogue record
  ... /dataplane/rsp/...                                          the same record calls for gateway datasets

It reuses the login and file calls of test_node.py.

Run inside the node's image:  python -m unittest discover -s tests -v
"""

import io
import json
import os
import re
import sys
import tempfile
import threading
import unittest
import urllib.parse
import zipfile
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest import mock

import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from pipeline_sdk import util  # noqa: E402

import main  # noqa: E402
from test_node import CSV, DATABANK, JSONL, PASSWORD, STATE, USER, FakeContext, FakeOutput, Handler  # noqa: E402

INDIA = timezone(timedelta(hours=5, minutes=30))
FOLDER = "flow/stamp/node/files"


def make_records():
    """30 daily-weather-like records: 3 per day for 2026-02-01 .. 2026-02-10, in India time."""
    rows = []
    for day in range(1, 11):
        for slot in range(3):
            moment = datetime(2026, 2, day, 6 + 6 * slot, 0, 0, tzinfo=INDIA)
            rows.append({"id": f"r{day:02d}-{slot}", "observationDateTime": moment.isoformat(), "temperature": 20 + day + slot})
    return rows


def make_features(count=12):
    """Point features on a line of longitude 74.0 + i * 0.5, latitude 12.0 + i * 0.1; the last one has no shape."""
    features = []
    for index in range(count):
        geometry = None if index == count - 1 else {"type": "Point", "coordinates": [74.0 + index * 0.5, 12.0 + index * 0.1]}
        features.append({"type": "Feature", "id": f"f.{index}", "properties": {"name": f"Place {index}", "rank": index}, "geometry": geometry})
    return features


def hourly(days):
    """24 records a day for `days` days from 2026-02-01 00:00 India time, ids like d01-00 (the day, the hour)."""
    rows = []
    for day in range(days):
        for hour in range(24):
            moment = datetime(2026, 2, 1, 0, 0, 0, tzinfo=INDIA) + timedelta(days=day, hours=hour)
            rows.append({"id": f"d{day + 1:02d}-{hour:02d}", "observationDateTime": moment.isoformat(), "temperature": 20 + (day + hour) % 15})
    return rows


def record(ident, name, services=("file", "ngsi-ld"), file_format="JSON"):
    """A catalogue record, shaped like the platform's: `resourceServer` lists the data services."""
    return {"id": ident, "name": name, "label": name, "fileFormat": file_format,
            "resourceServer": [{"name": service.upper(), "type": service} for service in services]}


class Api:
    def reset(self):
        self.records = make_records()
        self.page_key = "results"        # "results", "result", or None for a bare list
        self.totals = True               # include paginationInfo.totalPages
        self.past_end = "empty"          # what a page past the end looks like: "empty" or "no_data"
        self.ignore_page = False         # the server always sends everything, whatever the page
        self.max_window_seconds = None   # a search window longer than this answers "too large"
        self.window = None               # the platform's paging limit: a page that reaches past it answers 500 "all shards failed"
        self.complex_rows = make_records()   # complex-query rows: always kept in `observationDateTime`
        self.complex_key = None          # the answer is a bare list (as seen live); "results" puts it in an object
        self.complex_apply_q = False     # True: a `q` of the form field<op>number is applied to the rows
        self.complex_empty = "list"      # a period without data: "list" (200 and []) or "no_data" (400 "No data found")
        self.complex_cap = None          # the platform silently sends no more rows than this per page
        self.complex_window = None       # offset + limit past this answers 500 "all shards failed"
        self.features = make_features()
        self.features_paging = "next"    # "next" (links), "offset" (no links), "ignore" (everything, always), "other-host"
        self.number_matched = True
        self.claimed_matched = None      # a wrong numberMatched on purpose
        self.features_cap = None         # the most features per request this dataset allows; asking for more is refused
        self.fail_with = None            # (status, payload) answered to every data call
        self.zip_bytes = None
        self.zip_status = 200
        self.calls = []                  # dicts: method, path, query, body
        self.catalogue = []              # dataset records the catalogue knows (see `record`)
        self.catalogue_calls = []        # (method, path, body) of search and record look-ups
        self.catalogue_fails = False     # the catalogue answers 500
        self.gateway_paths = []          # data calls that came in under /dataplane/rsp
        self.other_host_hits = []


API = Api()


def parse_search_time(text):
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S%z")


class ApiHandler(Handler):
    """The login and file calls come from the base handler; the data APIs are added here."""

    def _check_auth(self):
        if STATE.expire_next_token and STATE.tokens_issued == 1:
            STATE.expire_next_token = False
            STATE.valid_token = None  # the token the node holds is now stale
        if not self._authorised():
            self._reply(401, {"type": "urn:dx:dataplane:notAuthorized", "title": "Not Authorized", "detail": "Missing credentials"})
            return False
        return True

    def _record(self, method, body=None):
        parts = urllib.parse.urlsplit(self.path)
        query = {key: values[0] for key, values in urllib.parse.parse_qs(parts.query).items()}
        API.calls.append({"method": method, "path": parts.path, "query": query, "body": body})
        return parts.path, query

    def _page(self, rows, query):
        page, size = int(query.get("page", 1)), int(query.get("size", 10))
        if API.window is not None and page * size > API.window:
            return 500, {"type": "dx:dataplane:internalServerError", "title": "Internal Server Error", "detail": "[es/search] failed: [search_phase_execution_exception] all shards failed."}
        if API.ignore_page:
            chunk, pages = rows, 1
        else:
            chunk = rows[(page - 1) * size : page * size]
            pages = max(1, -(-len(rows) // size))
        if page > 1 and not chunk and API.past_end == "no_data":
            return 400, {"type": "dx:dataplane:badRequest", "title": "Bad Request", "detail": "No data found for the given page"}
        payload = chunk if API.page_key is None else {API.page_key: chunk}
        if API.totals and API.page_key is not None:
            payload["paginationInfo"] = {"page": page, "size": size, "totalCount": len(rows), "totalPages": pages, "hasNext": page < pages}
        return 200, payload

    def _complex(self, body, query):
        """Complex Query as the platform really answers it: `temporalQ` is required, a period must be under 20 days,
        one `q` condition only, 100 rows unless a `limit` is given, and a bare list as the answer."""
        bad = lambda text: (400, {"type": "dx:dataplane:badRequest", "title": "Bad Request", "detail": text})
        if "temporalQ" not in body:
            return bad("missing required property 'temporalQ'")
        window = body["temporalQ"]
        start = datetime.fromisoformat(window["timeAt"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(window["endTimeAt"].replace("Z", "+00:00"))
        if end - start >= timedelta(days=20):
            return bad("time interval greater than 20 days is not allowed for sync queries")
        rows = [row for row in API.complex_rows if start <= datetime.fromisoformat(row["observationDateTime"]) <= end]
        condition = body.get("q")
        if condition:
            found = re.fullmatch(r"([A-Za-z_][\w/]*)(<=|>=|!=|==|<|>)(-?\d+(?:\.\d+)?)", condition)
            if not found:
                return bad("Invalid q parameter format")
            if API.complex_apply_q:
                field, operator, number = found.group(1), found.group(2), float(found.group(3))
                test = {"<": lambda a: a < number, ">": lambda a: a > number, "<=": lambda a: a <= number,
                        ">=": lambda a: a >= number, "==": lambda a: a == number, "!=": lambda a: a != number}[operator]
                rows = [row for row in rows if field in row and test(float(row[field]))]
        limit, offset = int(query.get("limit", 100)), int(query.get("offset", 0))
        if API.complex_window is not None and offset + limit > API.complex_window:
            return 500, {"type": "dx:dataplane:internalServerError", "title": "Internal Server Error", "detail": "[es/search] failed: [search_phase_execution_exception] all shards failed."}
        if API.complex_cap is not None:
            limit = min(limit, API.complex_cap)
        chunk = rows[offset : offset + limit]
        if not rows:
            if API.complex_empty == "no_data":
                return bad("No data found for the given period")
            chunk = []
        return 200, (chunk if API.complex_key is None else {API.complex_key: chunk})

    def _gateway(self):
        if self.path.startswith("/dataplane/rsp/"):
            API.gateway_paths.append(urllib.parse.urlsplit(self.path).path)
            self.path = "/dataplane/" + self.path[len("/dataplane/rsp/"):]

    def _search(self):
        body = json.loads(self._body() or "{}")
        parts = urllib.parse.urlsplit(self.path)
        API.catalogue_calls.append(("POST", parts.path, body))
        if not self._check_auth():
            return
        if API.catalogue_fails:
            return self._reply(500, {"title": "Internal Server Error"})
        assert body["searchCriteria"] == [{"searchType": "term", "field": "type", "values": ["adex:DataBank"]}]
        words = body["q"].lower().split()
        size = int(urllib.parse.parse_qs(parts.query)["size"][0])
        found = [item for item in API.catalogue if any(word in item["name"].lower() for word in words)]  # like the platform: any word
        return self._reply(200, {"type": "urn:dx:cat:success", "result": found[:size], "paginationInfo": {"totalCount": len(found)}})

    def do_POST(self):
        if self.path.startswith("/controlplane/iudx/v2/cat/search"):
            return self._search()
        self._gateway()
        if self.path.endswith("/protocol/openid-connect/token") or not (
            self.path.startswith("/dataplane/")
        ):
            return super().do_POST()
        body = json.loads(self._body() or "{}")
        path, query = self._record("POST", body)
        if not self._check_auth():
            return
        if API.fail_with:
            return self._reply(*API.fail_with)
        if path == f"/dataplane/ngsi-ld/v2/entities/{DATABANK}/search":
            criterion = body["searchCriteria"][0]
            start, end = (parse_search_time(value) for value in criterion["values"])
            if API.max_window_seconds is not None and (end - start).total_seconds() > API.max_window_seconds:
                return self._reply(400, {"type": "dx:dataplane:badRequest", "title": "Bad Request", "detail": "The result is too large, narrow the time window"})
            field = criterion["field"]
            rows = [row for row in API.records if field in row and start <= datetime.fromisoformat(row[field]) <= end]
            if not rows:
                return self._reply(400, {"type": "dx:dataplane:badRequest", "title": "Bad Request", "detail": "No data found between the given times"})
            return self._reply(*self._page(rows, query))
        if path == "/dataplane/ngsi-ld/v1/temporal/entityOperations/query":
            return self._reply(*self._complex(body, query))
        return self._reply(404, {})

    def do_GET(self):
        if self.path.startswith("/controlplane/iudx/v2/cat/item"):
            parts = urllib.parse.urlsplit(self.path)
            wanted = urllib.parse.parse_qs(parts.query).get("id", [""])[0]
            API.catalogue_calls.append(("GET", parts.path, wanted))
            if not self._check_auth():
                return
            if API.catalogue_fails:
                return self._reply(500, {"title": "Internal Server Error"})
            found = [item for item in API.catalogue if item["id"] == wanted]
            return self._reply(200, {"result": found}) if found else self._reply(404, {"title": "Not Found"})
        self._gateway()
        parts = urllib.parse.urlsplit(self.path)
        if parts.path == f"/v1/databanks/{DATABANK}/download":
            API.calls.append({"method": "GET", "path": parts.path, "query": {}, "body": None})
            if not self._check_auth():
                return
            if API.zip_status != 200:
                return self._reply(API.zip_status, {"success": False})
            if API.zip_bytes is None:
                return self._reply(200, {"success": True, "data": {}})
            port = self.server.server_port
            return self._reply(200, {"success": True, "data": {"downloadUrl": f"http://127.0.0.1:{port}/zip/dataset.zip", "expiresAt": "x"}})
        if parts.path == "/zip/dataset.zip":
            data = API.zip_bytes or b""
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            return self.wfile.write(data)
        if parts.path == f"/dataplane/ngsi-ld/v2/entities/{DATABANK}":
            path, query = self._record("GET")
            if not self._check_auth():
                return
            if API.fail_with:
                return self._reply(*API.fail_with)
            return self._reply(*self._page(API.records, query))
        if parts.path == f"/geoserver/collections/{DATABANK}/items":
            path, query = self._record("GET")
            if not self._check_auth():
                return
            if API.fail_with:
                return self._reply(*API.fail_with)
            return self._features(query)
        return super().do_GET()

    def _features(self, query):
        features = API.features
        if "bbox" in query:
            west, south, east, north = (float(value) for value in query["bbox"].split(","))
            features = [
                item for item in features
                if item["geometry"] and west <= item["geometry"]["coordinates"][0] <= east and south <= item["geometry"]["coordinates"][1] <= north
            ]
        offset, limit = int(query.get("offset", 1)) - 1, int(query.get("limit", API.features_cap or 10))
        if API.features_cap is not None and limit > API.features_cap:
            return self._reply(400, {"code": "Bad Request", "description": "[Bad Request] Validation error for parameter limit "
                                     f"in location QUERY: value should be <= {API.features_cap}.0."})
        if API.features_paging == "ignore":
            chunk = features
        else:
            chunk = features[offset : offset + limit]
        payload = {"type": "FeatureCollection", "features": chunk, "numberReturned": len(chunk)}
        if API.number_matched:
            payload["numberMatched"] = API.claimed_matched if API.claimed_matched is not None else len(features)
        links = [{"rel": "self", "href": f"http://127.0.0.1:{self.server.server_port}{self.path}"}]
        if API.features_paging in ("next", "other-host") and offset + limit < len(features):
            base = f"http://127.0.0.1:{self.server.server_port}"
            if API.features_paging == "other-host":
                base = f"http://127.0.0.1:{API.other_port}"
            following = {**{k: v for k, v in query.items() if k != "offset"}, "offset": offset + limit + 1}
            links.append({"rel": "next", "href": f"{base}/geoserver/collections/{DATABANK}/items?{urllib.parse.urlencode(following)}"})
        if API.features_paging != "offset":
            payload["links"] = links
        self._reply(200, payload)


class OtherHost(BaseHTTPRequestHandler):
    """A second server. A next link that points here must never be followed: the login token would go with it."""

    def log_message(self, *args):
        pass

    def do_GET(self):
        API.other_host_hits.append((self.path, self.headers.get("Authorization")))
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")


def make_zip(files):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, data in files.items():
            archive.writestr(name, data)
    return buffer.getvalue()


def table(parquet_bytes, order="1"):
    with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
        tmp.write(parquet_bytes)
        tmp.flush()
        columns = [column[0] for column in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{tmp.name}')").fetchall()]
        rows = duckdb.sql(f"SELECT * FROM read_parquet('{tmp.name}') ORDER BY {order}").fetchall()
    return columns, rows


class ApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), ApiHandler)
        cls.other = HTTPServer(("127.0.0.1", 0), OtherHost)
        for server in (cls.server, cls.other):
            threading.Thread(target=server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"
        API.other_port = cls.other.server_port

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.other.shutdown()

    def setUp(self):
        STATE.reset()
        API.reset()
        self.secrets = {"PLATFORM_USERNAME": USER, "PLATFORM_PASSWORD": PASSWORD}
        self.stored = {}

        def fake_upload(key, local_path, content_type=None):
            with open(local_path, "rb") as handle:
                self.stored[key] = (handle.read(), content_type)

        def fake_post_json(url, payload, **kwargs):
            if payload["name"] not in self.secrets:
                raise util.ApiError("not found", status=404, detail="")
            return {"value": self.secrets[payload["name"]]}

        for patch in (
            mock.patch.object(util, "post_json", fake_post_json),
            mock.patch.object(main.storage, "upload_file", fake_upload),
            mock.patch.dict(os.environ, {"BACKEND_URL": "http://backend.invalid", "API_KEY": "test-key"}),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        self.workdir = tempfile.mkdtemp()

    def run_node(self, **config):
        config = {
            "databank_id": DATABANK,
            "file_server_url": f"{self.base}/v1",
            "data_server_url": self.base,
            "token_url": f"{self.base}/auth/realms/iudx/protocol/openid-connect/token",
            **config,
        }
        output = FakeOutput()
        captured = io.StringIO()
        try:
            with redirect_stdout(captured):
                result = main.handler(FakeContext(config, output), self.workdir)
        finally:
            self.output_text = captured.getvalue()
        return result, output

    def records(self, **config):
        return self.run_node(read_mode="records", **config)

    def features(self, **config):
        return self.run_node(read_mode="features", **config)

    def calls_to(self, fragment):
        return [call for call in API.calls if fragment in call["path"]]

    # -- Dataset search by name or keyword ("Discovery") ---------------------------
    def test_a_full_name_picks_that_dataset_even_when_other_names_share_words(self):
        API.catalogue = [record("other-1", "Metro Stations in Agra"), record(DATABANK, "Green Belt Area in Agra"), record("other-2", "Rainfall in Agra")]
        result, _ = self.records(databank_id="", dataset_name="  green belt area in AGRA ")
        self.assertEqual(result["databankId"], DATABANK)
        self.assertEqual(result["rows"], 30)
        self.assertIn(f"Found the dataset: Green Belt Area in Agra — {DATABANK} (JSON)", self.output_text)

    def test_a_keyword_with_one_match_uses_it_in_every_mode(self):
        API.catalogue = [record(DATABANK, "Rahuri weather history", services=("file", "ngsi-ld", "ogc"))]
        for mode in ("records", "features"):
            result, _ = self.run_node(databank_id="", dataset_name="rahuri", read_mode=mode)
            self.assertEqual(result["databankId"], DATABANK, mode)
        API.zip_bytes = make_zip({"people.csv": CSV})
        result, _ = self.run_node(databank_id="", dataset_name="rahuri", zip_download=True)
        self.assertEqual(result["rows"], 3)

    def test_several_matches_stop_the_run_and_list_names_and_ids(self):
        API.catalogue = [record("id-a", "Rainfall in Kodagu", file_format="GPKG"), record("id-b", "Rainfall in Agra")]
        with self.assertRaisesRegex(main.PlatformError, "2 datasets match 'rainfall'.*Rainfall in Kodagu — id-a \\(GPKG\\); Rainfall in Agra — id-b"):
            self.records(databank_id="", dataset_name="rainfall")
        self.assertEqual(API.calls, [])  # no data was asked for

    def test_two_datasets_with_exactly_the_same_name_are_both_listed(self):
        API.catalogue = [record("id-a", "Flood points"), record("id-b", "Flood points")]
        with self.assertRaisesRegex(main.PlatformError, "id-a.*id-b"):
            self.records(databank_id="", dataset_name="flood points")

    def test_no_match_says_so(self):
        API.catalogue = [record("id-a", "Rainfall in Agra")]
        with self.assertRaisesRegex(main.PlatformError, "No dataset on the platform matches 'volcano'"):
            self.records(databank_id="", dataset_name="volcano")

    def test_a_failing_search_shows_the_platforms_answer(self):
        API.catalogue_fails = True
        with self.assertRaisesRegex(main.PlatformError, "HTTP 500"):
            self.records(databank_id="", dataset_name="rahuri")

    def test_the_id_wins_over_a_name_and_nothing_is_searched(self):
        self.records(dataset_name="anything")
        self.assertEqual([call for call in API.catalogue_calls if call[0] == "POST"], [])
        self.assertIn("using the ID", self.output_text)

    def test_neither_an_id_nor_a_name_is_refused_before_login(self):
        with self.assertRaisesRegex(main.PlatformError, "is required"):
            self.run_node(databank_id="", dataset_name="   ")
        self.assertEqual(API.catalogue_calls, [])

    # -- The dataset's record: hints and gateway datasets --------------------------
    def test_a_gateway_dataset_is_read_from_the_gateway_address_in_all_three_record_choices(self):
        API.catalogue = [record(DATABANK, "Live sensors", services=("file", "gateway"))]
        for choice in ("all", "between", "filter"):
            API.gateway_paths, API.calls = [], []
            self.records(records_query=choice, start_time="2026-02-01", end_time="2026-02-10")
            self.assertTrue(API.gateway_paths, choice)
            self.assertEqual(len(API.gateway_paths), len(self.calls_to("/dataplane/")), choice)

    def test_an_ordinary_dataset_does_not_use_the_gateway_address(self):
        API.catalogue = [record(DATABANK, "Weather")]
        self.records()
        self.assertEqual(API.gateway_paths, [])
        self.assertIn("The catalogue says this dataset offers: Files, Records", self.output_text)

    def test_the_wrong_mode_for_a_dataset_says_which_modes_it_offers(self):
        API.catalogue = [record(DATABANK, "Weather")]
        API.features = []
        with self.assertRaisesRegex(main.PlatformError, "no map features.*offers Files, Records, not Map features"):
            self.features()

    def test_a_catalogue_that_cannot_be_read_does_not_stop_a_run(self):
        API.catalogue_fails = True
        result, _ = self.records()
        self.assertEqual(result["rows"], 30)

    def test_files_mode_with_an_id_does_not_touch_the_catalogue(self):
        API.zip_bytes = make_zip({"people.csv": CSV})
        self.run_node(zip_download=True)
        self.assertEqual(API.catalogue_calls, [])

    # -- ZIP -------------------------------------------------------------------
    def test_a_zip_of_the_whole_dataset_is_unpacked_and_every_original_is_saved(self):
        API.zip_bytes = make_zip({"a/people.csv": CSV, "b/places.jsonl": JSONL})
        result, output = self.run_node(zip_download=True, file_key="*", use_file="a/people.csv")
        self.assertEqual({key: data for key, (data, _) in self.stored.items()}, {f"{FOLDER}/a/people.csv": CSV, f"{FOLDER}/b/places.jsonl": JSONL})
        self.assertEqual(table(output.uploaded)[1], [(1, "Asha", 34), (2, "Ravi", 41), (3, "Meera", 29)])
        self.assertTrue(result["zip"])
        self.assertEqual([path for path in STATE.requests if path.endswith("/files") or path.endswith("/files/download")], [])  # one ZIP, no per-file calls

    def test_a_zip_with_one_file_needs_no_file_path(self):
        API.zip_bytes = make_zip({"people.csv": CSV})
        result, output = self.run_node(zip_download="true")
        self.assertEqual(result["rows"], 3)

    def test_a_pattern_picks_files_out_of_the_zip(self):
        API.zip_bytes = make_zip({"2026/a.csv": CSV, "2026/b.csv": CSV, "2025/old.csv": CSV})
        result, _ = self.run_node(zip_download=True, file_key="2026/", use_file="2026/a.csv")
        self.assertEqual(sorted(self.stored), [f"{FOLDER}/2026/a.csv", f"{FOLDER}/2026/b.csv"])

    def test_a_zip_with_several_files_and_no_choice_fails_before_saving_anything(self):
        API.zip_bytes = make_zip({"a.csv": CSV, "b.csv": CSV})
        with self.assertRaisesRegex(main.PlatformError, "2 files"):
            self.run_node(zip_download=True, file_key="*")
        self.assertEqual(self.stored, {})

    def test_zip_folder_entries_are_ignored(self):
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("data/", b"")
            archive.writestr("data/people.csv", CSV)
        API.zip_bytes = buffer.getvalue()
        result, _ = self.run_node(zip_download=True)
        self.assertEqual(result["file"], "data/people.csv")

    def test_a_zip_entry_that_climbs_out_of_the_folder_is_refused_and_nothing_is_written_outside(self):
        API.zip_bytes = make_zip({"../evil.csv": CSV, "ok.csv": CSV})
        with self.assertRaisesRegex(main.PlatformError, "cannot be stored"):
            self.run_node(zip_download=True, file_key="*", use_file="ok.csv")
        self.assertFalse(os.path.exists(os.path.join(os.path.dirname(self.workdir), "evil.csv")))
        self.assertFalse(os.path.exists(os.path.join(self.workdir, "..", "evil.csv")))
        # the other file of the same ZIP is fine when asked for on its own
        result, _ = self.run_node(zip_download=True, file_key="ok.csv")
        self.assertEqual(result["file"], "ok.csv")

    def test_a_zip_that_unpacks_to_more_than_the_limit_is_refused(self):
        API.zip_bytes = make_zip({"zeros.csv": b"0" * 100000})
        with mock.patch.object(main, "MAX_DOWNLOAD_BYTES", 5000):
            with self.assertRaisesRegex(main.PlatformError, "larger than 2 GB"):
                self.run_node(zip_download=True)
        self.assertEqual(self.stored, {})

    def test_the_zip_file_is_removed_after_the_run(self):
        API.zip_bytes = make_zip({"people.csv": CSV})
        self.run_node(zip_download=True)
        self.assertFalse(os.path.exists(os.path.join(self.workdir, "dataset.zip")))

    def test_something_that_is_not_a_zip_is_explained(self):
        API.zip_bytes = b"this is not a zip file"
        with self.assertRaisesRegex(main.PlatformError, "could not be opened as a ZIP"):
            self.run_node(zip_download=True)

    def test_an_empty_zip_is_explained(self):
        API.zip_bytes = make_zip({})
        with self.assertRaisesRegex(main.PlatformError, "ZIP of the dataset is empty"):
            self.run_node(zip_download=True)

    def test_no_zip_link_and_no_permission_are_explained(self):
        with self.assertRaisesRegex(main.PlatformError, "did not give a ZIP download link"):
            self.run_node(zip_download=True)
        API.zip_status = 403
        with self.assertRaisesRegex(main.PlatformError, "not allowed to download this dataset"):
            self.run_node(zip_download=True)

    # -- Records: all, page by page ---------------------------------------------
    def test_all_records_are_read_page_by_page(self):
        result, output = self.records(page_size=7)
        columns, rows = table(output.uploaded, "id")
        self.assertEqual(len(rows), 30)
        self.assertEqual(columns, ["id", "observationDateTime", "temperature"])
        self.assertEqual(result["rows"], 30)
        self.assertEqual(result["pages"], 5)
        gets = self.calls_to("/entities/")
        self.assertEqual([call["query"]["page"] for call in gets], ["1", "2", "3", "4", "5"])
        self.assertTrue(all(call["query"]["size"] == "7" for call in gets))

    def test_reading_stops_at_an_empty_page_when_the_total_is_not_given(self):
        API.totals = False
        result, _ = self.records(page_size=10)
        self.assertEqual(result["rows"], 30)
        pages = [call["query"]["page"] for call in self.calls_to("/entities/")]
        self.assertEqual(pages, ["1", "1000", "2", "3", "4"])  # page 1, the deepest page the platform gives, then on to the empty page

    def test_reading_stops_at_a_no_data_error_past_the_end(self):
        API.totals = False
        API.past_end = "no_data"
        result, _ = self.records(page_size=10)
        self.assertEqual(result["rows"], 30)

    def test_both_spellings_of_the_records_key_and_a_bare_list_work(self):
        for key in ("results", "result", None):
            with self.subTest(key=key):
                API.page_key = key
                API.totals = False
                result, _ = self.records(page_size=100)
                self.assertEqual(result["rows"], 30)

    def test_a_server_that_ignores_the_page_number_does_not_loop_or_duplicate(self):
        API.ignore_page = True
        API.totals = False
        result, _ = self.records(page_size=10)
        self.assertEqual(result["rows"], 30)
        self.assertEqual(len(self.calls_to("/entities/")), 2)
        self.assertIn("same page again", self.output_text)

    def test_records_with_nested_values_and_missing_fields_are_kept(self):
        API.records = [
            {"id": "a", "location": {"lat": 1.5, "lon": 2.5}, "tags": ["x", "y"]},
            {"id": "b", "extra": "only here"},
        ]
        _, output = self.records()
        columns, rows = table(output.uploaded)
        self.assertEqual(len(rows), 2)
        self.assertIn("extra", columns)
        self.assertIn("location", columns)

    def test_no_records_is_an_error_that_says_what_to_check(self):
        API.records = []
        with self.assertRaisesRegex(main.PlatformError, "returned no records"):
            self.records()

    def test_more_records_than_the_limit_stops_with_a_message(self):
        with self.assertRaisesRegex(main.PlatformError, "more than 10 records"):
            self.records(page_size=7, max_records=10)

    def test_a_page_size_beyond_the_maximum_is_capped(self):
        self.records(page_size=999999)
        self.assertEqual(self.calls_to("/entities/")[0]["query"]["size"], str(main.RESULT_WINDOW // 2))
        self.assertIn("most the platform pages through", self.output_text)

    # -- Records: between two dates -----------------------------------------------
    def test_records_between_two_dates_send_the_search_body_with_the_offset_the_platform_accepts(self):
        result, output = self.records(records_query="between", start_time="2026-02-02", end_time="2026-02-03")
        call = self.calls_to("/search")[0]
        self.assertEqual(
            call["body"],
            {"searchCriteria": [{"searchType": "betweenTemporal", "field": "observationDateTime", "values": ["2026-02-02T00:00:00+05:30", "2026-02-03T23:59:59+05:30"]}]},
        )
        self.assertEqual(sorted(row[0] for row in table(output.uploaded, "id")[1]), [f"r0{d}-{s}" for d in (2, 3) for s in range(3)])

    def test_the_time_field_can_be_changed(self):
        with self.assertRaisesRegex(main.PlatformError, "returned no records.*'other_time' is the dataset's time field"):
            self.records(records_query="between", start_time="2026-02-02", end_time="2026-02-03", time_field="other_time")
        self.assertEqual(self.calls_to("/search")[0]["body"]["searchCriteria"][0]["field"], "other_time")

    def test_times_with_zones_and_spaces_are_understood(self):
        self.records(records_query="between", start_time="2026-02-02 06:00:00", end_time="2026-02-02T06:00:00Z")
        values = self.calls_to("/search")[0]["body"]["searchCriteria"][0]["values"]
        self.assertEqual(values, ["2026-02-02T06:00:00+05:30", "2026-02-02T06:00:00+00:00"])
        self.records(records_query="between", start_time="2026-02-02T06:00:00+0530", end_time="2026-02-02T06:00:00+05:30")
        values = self.calls_to("/search")[-1]["body"]["searchCriteria"][0]["values"]
        self.assertEqual(values, ["2026-02-02T06:00:00+05:30", "2026-02-02T06:00:00+05:30"])

    def test_a_window_that_is_too_large_is_cut_in_half_and_nothing_is_read_twice(self):
        API.max_window_seconds = 2 * 24 * 3600
        result, output = self.records(records_query="between", start_time="2026-02-01", end_time="2026-02-10")
        ids = [row[0] for row in table(output.uploaded, "id")[1]]
        self.assertEqual(len(ids), 30)
        self.assertEqual(len(set(ids)), 30)
        self.assertIn("two halves", self.output_text)

    def test_a_dataset_bigger_than_the_paging_limit_is_read_in_time_windows(self):
        API.totals = False
        API.window = 20
        with mock.patch.object(main, "RESULT_WINDOW", 20):
            result, output = self.records(page_size=5)
        ids = [row[0] for row in table(output.uploaded, "id")[1]]
        self.assertEqual(len(ids), 30)
        self.assertEqual(len(set(ids)), 30)
        self.assertIn("in time windows instead", self.output_text)

    def test_records_the_time_windows_cannot_reach_are_reported_instead_of_silently_dropped(self):
        API.window = 20
        API.records = make_records() + [{"id": "ancient", "observationDateTime": "1850-01-01T06:00:00+05:30", "temperature": 1}]
        with mock.patch.object(main, "RESULT_WINDOW", 20):
            with self.assertRaisesRegex(main.PlatformError, "holds 31 records, but only 30 could be read.*before 1900"):
                self.records(page_size=5)

    def test_the_platforms_own_total_is_mentioned_when_the_set_is_read_in_windows(self):
        API.window = 20
        with mock.patch.object(main, "RESULT_WINDOW", 20):
            self.records(page_size=5)
        self.assertIn("The platform says it holds 30 records", self.output_text)

    def test_ids_that_look_like_uuids_stay_text(self):
        API.records = [{"id": "04bf3f4e-d74e-11f0-a2ba-eb694a98984a", "n": 1}, {"id": "14bf3f4e-d74e-11f0-a2ba-eb694a98984a", "n": 2}]
        _, output = self.records()
        with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
            tmp.write(output.uploaded)
            tmp.flush()
            types = dict(duckdb.sql(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{tmp.name}'))").fetchall())
        self.assertEqual(types["id"], "VARCHAR")
        self.assertEqual(types["n"], "BIGINT")

    def test_a_small_dataset_is_still_read_with_plain_paging_under_the_limit(self):
        API.totals = False
        API.window = 40
        with mock.patch.object(main, "RESULT_WINDOW", 40):
            result, _ = self.records(page_size=5)  # 30 records: pages 1..6, the deepest page (8) is empty
        self.assertEqual(result["rows"], 30)
        self.assertEqual(self.calls_to("/search"), [])
        self.assertNotIn("time windows", self.output_text)

    def test_a_very_wide_period_is_cut_where_needed_and_nothing_is_read_twice(self):
        API.window = 20
        with mock.patch.object(main, "RESULT_WINDOW", 20):
            result, output = self.records(page_size=5, records_query="between", start_time="1900-01-01", end_time="2030-12-31")
        ids = [row[0] for row in table(output.uploaded, "id")[1]]
        self.assertEqual(sorted(ids), sorted(row["id"] for row in make_records()))

    def test_a_paging_limit_smaller_than_expected_ends_with_a_clear_message(self):
        API.totals = False
        API.window = 20  # the platform really stops at 20, but the node was told to expect 100
        with mock.patch.object(main, "RESULT_WINDOW", 100):
            with self.assertRaisesRegex(main.PlatformError, "even a very short time window holds too many records"):
                self.records(page_size=5)

    def test_a_window_that_is_always_too_large_ends_with_a_clear_message(self):
        API.max_window_seconds = 0
        with self.assertRaisesRegex(main.PlatformError, "too many records"):
            self.records(records_query="between", start_time="2026-02-01", end_time="2026-02-02")

    def test_a_window_with_no_data_is_an_error_not_an_empty_output(self):
        with self.assertRaisesRegex(main.PlatformError, "returned no records"):
            self.records(records_query="between", start_time="2030-01-01", end_time="2030-01-02")

    def test_between_needs_both_times_and_readable_ones(self):
        with self.assertRaisesRegex(main.PlatformError, "needs both"):
            self.records(records_query="between", start_time="2026-02-02")
        with self.assertRaisesRegex(main.PlatformError, "not a date or time I can read: 'last week'"):
            self.records(records_query="between", start_time="last week", end_time="2026-02-03")
        with self.assertRaisesRegex(main.PlatformError, "earlier than"):
            self.records(records_query="between", start_time="2026-02-05", end_time="2026-02-03")
        self.assertEqual(API.calls, [])  # nothing was asked of the platform

    # -- Records: complex query ---------------------------------------------------
    def test_a_complex_query_sends_the_explorers_body(self):
        result, output = self.records(
            records_query="filter", start_time="2026-02-02", end_time="2026-02-03", filter_q="apmc==067", pick_fields="a, b ,c", time_field="obs"
        )
        call = self.calls_to("/entityOperations/query")[0]
        self.assertEqual(call["method"], "POST")
        self.assertEqual(
            call["body"],
            {
                "type": "Query",
                "entities": [{"id": DATABANK}],
                "temporalQ": {"timerel": "between", "timeAt": "2026-02-01T18:30:00Z", "endTimeAt": "2026-02-03T18:29:59Z", "timeproperty": "obs"},
                "q": "apmc==067",
                "pick": "a,b,c",
            },
        )
        self.assertEqual(result["rows"], 6)  # 3 records a day, 2 days
        self.assertEqual((call["query"]["limit"], call["query"]["offset"]), ("1000", "0"))  # the platform's own default is only 100

    def test_a_complex_query_without_a_filter_or_field_list_leaves_them_out(self):
        self.records(records_query="filter", start_time="2026-02-02", end_time="2026-02-03")
        body = self.calls_to("/entityOperations/query")[0]["body"]
        self.assertNotIn("q", body)
        self.assertNotIn("pick", body)
        self.assertEqual(body["temporalQ"]["timeproperty"], "observationDateTime")

    def test_a_complex_query_needs_its_dates(self):
        with self.assertRaisesRegex(main.PlatformError, "needs both"):
            self.records(records_query="filter", filter_q="apmc==067")

    def test_an_empty_complex_query_answer_is_an_error_and_the_log_says_what_the_platform_answered(self):
        API.complex_rows = []
        with self.assertRaisesRegex(main.PlatformError, "returned no records"):
            self.records(records_query="filter", start_time="2026-02-02", end_time="2026-02-03")
        self.assertIn("answered the complex query with no records", self.output_text)

    def test_a_long_period_is_read_in_pieces_of_less_than_20_days_without_gaps_or_repeats(self):
        API.complex_rows = hourly(60)  # 1,440 records over 60 days from 2026-02-01 00:00 India time
        result, output = self.records(records_query="filter", start_time="2026-02-01", end_time="2026-04-01")
        # each piece is asked page after page until a page comes back empty, so count the first page of each
        calls = [call for call in self.calls_to("/entityOperations/query") if call["query"]["offset"] == "0"]
        self.assertEqual(len(calls), 3)
        spans = []
        for call in calls:
            window = call["body"]["temporalQ"]
            first = datetime.fromisoformat(window["timeAt"].replace("Z", "+00:00"))
            last = datetime.fromisoformat(window["endTimeAt"].replace("Z", "+00:00"))
            spans.append((first, last))
            self.assertLess(last - first, timedelta(days=20))
        for (_, last), (first, _) in zip(spans, spans[1:]):
            self.assertEqual(first - last, timedelta(seconds=1))  # the next piece starts right after the last one
        self.assertEqual(result["rows"], 1440)
        ids = [row[0] for row in table(output.uploaded)[1]]
        self.assertEqual(len(set(ids)), 1440)
        self.assertIn("pieces", self.output_text)

    def test_a_piece_with_more_rows_than_one_page_is_read_page_after_page(self):
        API.complex_rows = hourly(10)  # 240 records
        result, output = self.records(records_query="filter", start_time="2026-02-01", end_time="2026-02-10", page_size=100)
        calls = self.calls_to("/entityOperations/query")
        self.assertEqual([(call["query"]["limit"], call["query"]["offset"]) for call in calls], [("100", "0"), ("100", "100"), ("100", "200")])
        self.assertEqual(result["rows"], 240)

    def test_a_platform_that_sends_fewer_rows_than_asked_for_loses_nothing(self):
        API.complex_rows = hourly(10)
        API.complex_cap = 100  # asked for 1,000 a page, sends 100
        result, _ = self.records(records_query="filter", start_time="2026-02-01", end_time="2026-02-10")
        self.assertEqual(result["rows"], 240)

    def test_a_period_the_platform_cannot_page_through_is_cut_in_half_and_complete(self):
        API.complex_rows = hourly(10)
        API.complex_window = 150  # offset + limit may not go past 150
        result, output = self.records(records_query="filter", start_time="2026-02-01", end_time="2026-02-10", page_size=100)
        ids = [row[0] for row in table(output.uploaded)[1]]
        self.assertEqual(result["rows"], 240)
        self.assertEqual(len(set(ids)), 240)

    def test_a_piece_without_data_does_not_stop_the_others(self):
        rows = hourly(60)
        API.complex_rows = [row for row in rows if not (21 <= int(row["id"].split("-")[0][1:]) <= 40)]  # nothing on days 21-40
        API.complex_empty = "no_data"
        result, _ = self.records(records_query="filter", start_time="2026-02-01", end_time="2026-04-01")
        self.assertEqual(result["rows"], len(API.complex_rows))
        self.assertGreater(result["rows"], 0)

    def test_the_answer_may_also_come_in_an_object(self):
        API.complex_key = "results"
        result, _ = self.records(records_query="filter", start_time="2026-02-02", end_time="2026-02-03")
        self.assertEqual(result["rows"], 6)

    def test_one_filter_condition_is_applied_by_the_platform(self):
        API.complex_apply_q = True
        result, output = self.records(records_query="filter", start_time="2026-02-01", end_time="2026-02-10", filter_q="temperature>30")
        temperatures = [row[2] for row in table(output.uploaded)[1]]
        self.assertTrue(temperatures)
        self.assertTrue(all(value > 30 for value in temperatures))
        self.assertLess(result["rows"], 30)

    def test_two_filter_conditions_with_a_semicolon_get_the_platforms_own_refusal(self):
        with self.assertRaisesRegex(main.PlatformError, "HTTP 400.*Invalid q parameter format"):
            self.records(records_query="filter", start_time="2026-02-01", end_time="2026-02-10", filter_q="temperature>30;temperature<35")

    def test_more_than_five_columns_are_refused_before_anything_is_asked(self):
        with self.assertRaisesRegex(main.PlatformError, "at most 5"):
            self.records(records_query="filter", start_time="2026-02-01", end_time="2026-02-10", pick_fields="a,b,c,d,e,f")
        self.assertEqual(API.calls, [])

    def test_a_period_needing_too_many_pieces_is_refused_before_anything_is_asked(self):
        with self.assertRaisesRegex(main.PlatformError, "pieces of 20 days.*at most 2000"):
            self.records(records_query="filter", start_time="1900-01-01", end_time="2026-02-01")
        self.assertEqual(API.calls, [])

    def test_an_unknown_records_choice_is_refused_before_anything_is_asked(self):
        with self.assertRaisesRegex(main.PlatformError, "must be one of: all, between, filter"):
            self.records(records_query="everything")
        self.assertEqual(API.calls, [])

    # -- Records: what the platform can answer ------------------------------------
    def test_the_platforms_own_error_text_is_shown(self):
        API.fail_with = (400, {"type": "dx:dataplane:badRequest", "title": "Bad Request", "detail": "q: unknown attribute zzz"})
        with self.assertRaisesRegex(main.PlatformError, "HTTP 400.*unknown attribute zzz"):
            self.records()

    def test_no_permission_and_not_found_say_what_to_do(self):
        API.fail_with = (403, {"title": "Forbidden"})
        with self.assertRaisesRegex(main.PlatformError, "not allowed to read the records.*request access"):
            self.records()
        API.fail_with = (404, {})
        with self.assertRaisesRegex(main.PlatformError, "could not find the records.*offers this way of reading"):
            self.records()

    def test_an_answer_with_no_list_of_records_is_explained(self):
        with mock.patch.object(ApiHandler, "_page", lambda self, rows, query: (200, {"status": "ok", "count": 3})):
            with self.assertRaisesRegex(main.PlatformError, "Could not find the records.*count, status"):
                self.records()

    def test_an_expired_token_triggers_one_new_login_in_records_mode(self):
        STATE.expire_next_token = True
        result, _ = self.records(page_size=100)
        self.assertEqual(result["rows"], 30)
        self.assertEqual(STATE.tokens_issued, 2)

    def test_a_login_the_data_server_never_accepts_is_a_clear_error(self):
        with mock.patch.object(ApiHandler, "_authorised", lambda self: False):
            with self.assertRaisesRegex(main.PlatformError, "did not accept your login for the records"):
                self.records()

    def test_neither_password_nor_token_is_logged_in_the_new_modes(self):
        for run in (lambda: self.records(page_size=100), lambda: self.features(page_size=100)):
            run()
            for secret in (PASSWORD, "token-1", "token-2"):
                self.assertNotIn(secret, self.output_text)

    # -- Map features ---------------------------------------------------------------
    def test_all_features_become_rows_with_geojson_text_shapes(self):
        result, output = self.features(page_size=5)
        columns, rows = table(output.uploaded, '"rank"')
        self.assertEqual(columns, ["name", "rank", "geometry"])
        self.assertEqual(len(rows), 12)
        self.assertEqual(rows[0], ("Place 0", 0, '{"type":"Point","coordinates":[74.0,12.0]}'))
        self.assertIsNone(rows[-1][2])  # the feature without a shape stays, with an empty geometry
        self.assertEqual(result["pages"], 3)
        self.assertEqual(self.calls_to("/items")[0]["query"], {"limit": "5"})

    def test_paging_by_position_works_when_the_platform_sends_no_links(self):
        API.features_paging = "offset"
        result, _ = self.features(page_size=5)
        self.assertEqual(result["rows"], 12)
        self.assertEqual([call["query"].get("offset") for call in self.calls_to("/items")], [None, "6", "11"])

    def test_paging_by_position_neither_repeats_nor_skips_a_feature(self):
        API.features_paging = "offset"  # the platform counts `offset` from 1
        _, output = self.features(page_size=5)
        _, rows = table(output.uploaded, '"rank"')
        self.assertEqual([row[1] for row in rows], list(range(12)))

    def test_a_dataset_that_allows_fewer_features_per_request_is_still_read_whole(self):
        for paging in ("next", "offset"):
            with self.subTest(paging=paging):
                API.reset()
                API.features_paging, API.features_cap = paging, 5
                result, output = self.features()  # the default asks for 1000 at a time
                _, rows = table(output.uploaded, '"rank"')
                self.assertEqual([row[1] for row in rows], list(range(12)))
                self.assertEqual([call["query"]["limit"] for call in self.calls_to("/items")], ["1000", "5", "5", "5"])
                self.assertEqual(result["pages"], 3)
                self.assertIn("at most 5 features per request", self.output_text)

    def test_the_cap_is_kept_inside_a_map_box(self):
        API.features_cap = 2
        result, _ = self.features(bbox="74.0,12.0,76.2,12.45")
        self.assertEqual(result["rows"], 5)
        self.assertEqual({call["query"]["bbox"] for call in self.calls_to("/items")}, {"74.0,12.0,76.2,12.45"})

    def test_more_features_than_the_safety_limit_stops_at_the_first_answer(self):
        with self.assertRaisesRegex(main.PlatformError, r"more than 8 features \(12 in all\).*map box"):
            self.features(page_size=5, max_records=8)
        self.assertEqual(len(self.calls_to("/items")), 1)

    def test_another_refusal_is_not_mistaken_for_the_per_request_cap(self):
        API.fail_with = (400, {"code": "Bad Request", "description": "Invalid parameters in request [startIndex]"})
        with self.assertRaisesRegex(main.PlatformError, "HTTP 400.*startIndex"):
            self.features()
        self.assertEqual(len(self.calls_to("/items")), 1)

    def test_a_next_link_to_another_server_is_never_followed(self):
        API.features_paging = "other-host"
        result, _ = self.features(page_size=5)
        self.assertEqual(result["rows"], 12)  # paged by position on the right server instead
        self.assertEqual(API.other_host_hits, [])  # the token never left for the other host

    def test_a_server_that_sends_everything_every_time_gives_no_duplicates(self):
        API.features_paging = "ignore"
        result, _ = self.features(page_size=5)
        self.assertEqual(result["rows"], 12)

    def test_a_server_that_sends_everything_and_gives_no_total_stops_at_the_repeat(self):
        API.features_paging = "ignore"
        API.number_matched = False
        result, _ = self.features(page_size=5)
        self.assertEqual(result["rows"], 12)
        self.assertIn("same page again", self.output_text)

    def test_features_missing_from_the_total_the_platform_announced_are_an_error(self):
        API.claimed_matched = 20
        with self.assertRaisesRegex(main.PlatformError, "20 features match, but only 12"):
            self.features(page_size=5)

    def test_the_map_box_is_sent_with_its_coordinate_system_and_filters_the_features(self):
        result, _ = self.features(bbox="74.0, 12.0 76.2,12.45")
        query = self.calls_to("/items")[0]["query"]
        self.assertEqual(query["bbox"], "74.0,12.0,76.2,12.45")
        self.assertEqual(query["bbox-crs"], main.CRS84)
        self.assertEqual(result["rows"], 5)  # the features 0..4 lie inside the box
        self.assertTrue(result["boxed"])

    def test_the_map_box_coordinate_system_can_be_changed(self):
        self.features(bbox="74,12,76,13", bbox_crs="http://www.opengis.net/def/crs/EPSG/0/4326")
        self.assertEqual(self.calls_to("/items")[0]["query"]["bbox-crs"], "http://www.opengis.net/def/crs/EPSG/0/4326")

    def test_a_bad_map_box_is_refused_before_anything_is_asked(self):
        for bad in ("74,12,76", "a,b,c,d", "74,13,76,12", "nan,1,2,3"):
            with self.subTest(bad=bad):
                with self.assertRaisesRegex(main.PlatformError, "Map box"):
                    self.features(bbox=bad)
        self.assertEqual(API.calls, [])

    def test_a_box_with_no_features_is_explained(self):
        with self.assertRaisesRegex(main.PlatformError, "no map features.*map box"):
            self.features(bbox="0,0,1,1")

    def test_a_dataset_with_no_features_is_explained(self):
        API.features = []
        with self.assertRaisesRegex(main.PlatformError, "no map features"):
            self.features()

    def test_an_answer_that_is_not_a_feature_collection_is_explained(self):
        API.fail_with = (200, {"hello": "world"})
        with self.assertRaisesRegex(main.PlatformError, "not a GeoJSON FeatureCollection"):
            self.features()

    def test_features_errors_name_the_problem(self):
        API.fail_with = (403, {"description": "Forbidden"})
        with self.assertRaisesRegex(main.PlatformError, "not allowed to read the map features"):
            self.features()
        API.fail_with = (404, {})
        with self.assertRaisesRegex(main.PlatformError, "OGC one"):
            self.features()

    # -- the form and the choice of mode ---------------------------------------------
    def test_an_unknown_way_of_reading_is_refused_before_logging_in(self):
        with self.assertRaisesRegex(main.PlatformError, "must be one of: files, records, features"):
            self.run_node(read_mode="stac")
        self.assertEqual(STATE.tokens_issued, 0)

    def test_the_default_is_files_so_old_pipelines_keep_working(self):
        result, _ = self.run_node()
        self.assertEqual(result["file"], "people.csv")
        self.assertFalse(result["zip"])

    def test_the_mode_names_are_case_insensitive(self):
        result, _ = self.run_node(read_mode="Records", page_size=100)
        self.assertEqual(result["mode"], "records")


class FormTests(unittest.TestCase):
    """node.json (the form the user fills in) must match what main.py reads."""

    @classmethod
    def setUpClass(cls):
        with open(os.path.join(os.path.dirname(__file__), "..", "node.json"), encoding="utf-8") as handle:
            cls.node = json.load(handle)
        with open(os.path.join(os.path.dirname(__file__), "..", "main.py"), encoding="utf-8") as handle:
            cls.code = handle.read()

    def test_every_form_field_is_read_by_the_code(self):
        for key in self.node["config"]:
            if key == "name":
                continue  # the node's own name, used by the platform
            self.assertIn(f'"{key}"', self.code, f"main.py never reads the form field '{key}'")

    def test_zip_setting_is_a_dropdown_the_editor_can_change(self):
        """The editor's on/off switch on custom nodes does not toggle, so ZIP is a yes/no dropdown."""
        field = self.node["config"]["zip_download"]
        self.assertEqual(field["type"], "select")
        self.assertEqual(field["default"], "no")
        self.assertEqual([main._flag({"zip_download": option["value"]}, "zip_download") for option in field["options"]], [False, True])
        self.assertNotIn("boolean", [other["type"] for other in self.node["config"].values()])

    def test_the_way_of_reading_is_a_dropdown_that_matches_the_code(self):
        field = self.node["config"]["read_mode"]
        self.assertEqual(field["type"], "select")
        self.assertEqual([option["value"] for option in field["options"]], list(main.READ_MODES))
        self.assertEqual(field["default"], "files")
        field = self.node["config"]["records_query"]
        self.assertEqual([option["value"] for option in field["options"]], list(main.RECORDS_QUERIES))
        self.assertEqual(field["default"], "all")

    def test_the_form_defaults_agree_with_the_code(self):
        config = self.node["config"]
        self.assertEqual(config["max_files"]["default"], main.DEFAULT_MAX_FILES)
        self.assertEqual(config["page_size"]["default"], main.DEFAULT_PAGE_SIZE)
        self.assertEqual(config["max_records"]["default"], main.DEFAULT_MAX_RECORDS)
        self.assertEqual(config["time_field"]["default"], main.DEFAULT_TIME_FIELD)
        self.assertEqual(config["bbox_crs"]["default"], main.CRS84)
        self.assertEqual(config["page_size"]["validation"]["maximum"], main.MAX_PAGE_SIZE)

    def test_only_the_node_name_is_required_and_the_output_is_unchanged(self):
        required = [key for key, field in self.node["config"].items() if field.get("required")]
        self.assertEqual(sorted(required), ["name"])  # either the dataset ID or a name to search for
        self.assertEqual(self.node["outputFiles"][0]["path"], "{{artifacts}}/{{pipeline.name}}/{{execution.timestamp}}/{{node.name}}/result.parquet")
        self.assertFalse(self.node["hasInput"])


if __name__ == "__main__":
    unittest.main()
