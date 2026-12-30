"""Data Access Node (Storage v2).

A source node (no upstream input). It logs in to the platform as the user and reads
a dataset in ONE of three ways, chosen with "What do you want to read?" (read_mode).
The platform's API Explorer offers the same three families of calls:

  files     (every dataset; the default)
            downloads the file(s) from the dataset's databank through the platform's file
            server and keeps the ORIGINAL files, unchanged, in one folder of the user's
            artifacts (it shows up in the File Browser). One of them (the only one, or the
            one named in "File for the next nodes") is also written as Parquet, which is what
            the next nodes read. Optionally the whole dataset comes as one ZIP.
  records   (JSON datasets served by the NGSI-LD data API)
            all records page by page, the records between two dates, or a complex query
            (time range + filter + chosen fields). The records are written as Parquet.
  features  (GeoPackage datasets served by the OGC Features API)
            all map features, optionally only those inside a map box. Written as Parquet with
            a `geometry` column that holds each shape as GeoJSON text.

The dataset is given by its ID, or looked up by name or keyword in the platform's catalogue.

Flow (the same calls the platform's own website and API Explorer make):
  1. username / password come from the user's stored secrets (env.get_secret);
  2. POST <login>   grant_type=password  -> short-lived access token (the same token for every mode);
     catalogue: POST <data>/controlplane/iudx/v2/cat/search (only when no ID is given),
               GET  <data>/controlplane/iudx/v2/cat/item?id (records and features: hints, gateway datasets);
  3. files:    POST <files>/databanks/{id}/files, then .../files/download (or GET .../download for the ZIP);
     records:  GET  <data>/dataplane/ngsi-ld/v2/entities/{id}?page&size,
               POST <data>/dataplane/ngsi-ld/v2/entities/{id}/search?page&size,
               POST <data>/dataplane/ngsi-ld/v1/temporal/entityOperations/query;
     features: GET  <data>/geoserver/collections/{id}/items?limit&bbox&bbox-crs;
  4. convert what came back to Parquet and upload it as the node's output.

The password and the token are never logged. The password and username are
also registered for log masking by the SDK when fetched.
"""

import fnmatch
import hashlib
import json
import math
import mimetypes
import os
import re
import shutil
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timedelta, timezone

import duckdb
from pipeline_sdk import context, env, storage
from pipeline_sdk.context import log

NODE_VERSION = "2026-12-30.2"

DEFAULT_TOKEN_URL = "https://platform.iudx.io/auth/realms/iudx/protocol/openid-connect/token"
DEFAULT_FILE_SERVER = "https://platform.iudx.io/files-connect-api/v1"
# The data APIs live under the same host: NGSI-LD records at /dataplane, OGC map features at /geoserver.
DEFAULT_DATA_SERVER = "https://platform.iudx.io"
CRS84 = "http://www.opengis.net/def/crs/OGC/1.3/CRS84"  # longitude, latitude: the platform explorer's own default
# The client the platform's own website logs in with (public client, user login).
CLIENT_ID = "angular-client"
DEFAULT_USERNAME_SECRET = "PLATFORM_USERNAME"
DEFAULT_PASSWORD_SECRET = "PLATFORM_PASSWORD"

MAX_DOWNLOAD_BYTES = 2 * 1024 * 1024 * 1024  # refuse anything bigger than 2 GiB (all files together)
ORIGINALS_FOLDER = "files"  # inside the node's output folder
LIST_LIMIT = 1000
SUPPORTED_EXTENSIONS = (".csv", ".json", ".jsonl", ".ndjson", ".geojson", ".gpkg", ".parquet")
DEFAULT_MAX_FILES = 500
SPATIAL_EXTENSION_DIR = "/opt/duckdb_extensions"  # where the Dockerfile installs the spatial add-on
MAX_GEOJSON_BYTES = 500 * 1024 * 1024  # a GeoJSON file is read into memory, so it has a lower limit

READ_FILES, READ_RECORDS, READ_FEATURES = "files", "records", "features"
READ_MODES = (READ_FILES, READ_RECORDS, READ_FEATURES)
RECORDS_ALL, RECORDS_BETWEEN, RECORDS_FILTER = "all", "between", "filter"
RECORDS_QUERIES = (RECORDS_ALL, RECORDS_BETWEEN, RECORDS_FILTER)
DEFAULT_TIME_FIELD = "observationDateTime"  # the time field the platform's own examples use
DEFAULT_PAGE_SIZE = 1000
MAX_PAGE_SIZE = 10000
DEFAULT_MAX_RECORDS = 500000
MAX_PAGES = 100000  # a hard stop so a misbehaving server can never keep the node paging for ever
# The platform's record search will not give anything past the 10,000th record of one result set: asking for
# page 21 of 500 fails with "all shards failed". Bigger sets are read in time windows that each fit.
RESULT_WINDOW = 10000
# The platform's catalogue ("Discovery"): search for datasets by words, and read one dataset's record.
CATALOGUE_PATH = "/controlplane/iudx/v2/cat"
DATASET_TYPE = "adex:DataBank"
SEARCH_SIZE = 20
MODE_LABELS = {READ_FILES: "Files", READ_RECORDS: "Records", READ_FEATURES: "Map features"}
MAX_SPLITS = 40  # how deep a time window may be cut in half (a 127-year window is down to one second by then)
# The complex query only answers for a period shorter than 20 days ("time interval greater than 20 days is not
# allowed for sync queries"), so a longer period is read in pieces of 20 days. It also allows at most 5 columns
# in `pick`, and sends only 100 rows unless it is given a `limit`.
COMPLEX_DAYS = 20
MAX_COMPLEX_PIECES = 2000
MAX_PICK = 5
COMPLEX_DEFAULT_LIMIT = 100  # what the platform sends when no limit is given: a page this short cannot be taken as "the last one"
INDIA = timezone(timedelta(hours=5, minutes=30))  # the zone assumed when a time is typed without one


class PlatformError(Exception):
    """A problem the user can act on; the message is safe to show."""


def _request(method, url, *, json_body=None, form=None, token=None, timeout=60):
    """One HTTP call; returns (status, parsed JSON or {}). Never raises on an HTTP error status."""
    headers = {}
    data = None
    if form is not None:
        data = urllib.parse.urlencode(form).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    elif json_body is not None:
        data = json.dumps(json_body).encode()
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
            status = response.status
    except urllib.error.HTTPError as error:
        raw = error.read()
        status = error.code
    except urllib.error.URLError as error:
        raise PlatformError(f"Could not reach {urllib.parse.urlparse(url).netloc}: {error.reason}") from error
    try:
        return status, json.loads(raw or b"{}")
    except ValueError:
        return status, {}


def login(token_url, username, password):
    """Password login; returns an access token. The password never appears in an error."""
    status, body = _request(
        "POST",
        token_url,
        form={"grant_type": "password", "client_id": CLIENT_ID, "username": username, "password": password},
    )
    if status == 200 and isinstance(body.get("access_token"), str):
        return body["access_token"]
    reason = body.get("error_description") or body.get("error") or f"HTTP {status}"
    raise PlatformError(
        f"Could not log in to the platform ({reason}). "
        "Check that the username and password secrets hold your own platform login."
    )


class Session:
    """One platform login, with one automatic re-login when the token has expired.

    The same token is accepted by the file server and by the data APIs: the platform's own
    API Explorer sends the logged-in user's token to all of them."""

    def __init__(self, token_url, username, password):
        self.token_url = token_url
        self._username = username
        self._password = password
        self._token = login(token_url, username, password)

    def request(self, method, url, json_body=None):
        """One authorised call; returns (status, parsed JSON or {}). The token is only ever sent to `url`."""
        for attempt in (1, 2):
            status, answer = _request(method, url, json_body=json_body, token=self._token)
            if status == 401 and attempt == 1:
                log("The access token expired; logging in again")
                self._token = login(self.token_url, self._username, self._password)
                continue
            return status, answer
        raise AssertionError("unreachable")


class FileServer(Session):
    """The file server."""

    def __init__(self, base_url, token_url, username, password):
        super().__init__(token_url, username, password)
        self.base = base_url.rstrip("/")

    def _post(self, path, body):
        return self.request("POST", f"{self.base}{path}", body)

    def list_files(self, databank_id):
        status, answer = self._post(
            f"/databanks/{databank_id}/files",
            {"prefix": "", "maxKeys": LIST_LIMIT, "delimiter": "/", "recursive": True},
        )
        if status == 403:
            raise PlatformError("The platform says you are not allowed to read this dataset.")
        if status != 200:
            raise PlatformError(f"The file server could not list the files (HTTP {status}).")
        files = (answer.get("data") or {}).get("files") or []
        return [item for item in files if isinstance(item, dict) and item.get("key")]

    def download_link(self, databank_id, key):
        status, answer = self._post(f"/databanks/{databank_id}/files/download", {"key": key, "presigned": True})
        if status == 403:
            raise PlatformError("The platform says you are not allowed to download this file.")
        if status == 404:
            raise PlatformError(f"The file '{key}' was not found in the dataset.")
        link = (answer.get("data") or {}).get("presignedUrl")
        if status != 200 or not link:
            raise PlatformError(f"The file server did not give a download link (HTTP {status}).")
        return link

    def zip_link(self, databank_id):
        """The temporary link to the whole dataset as one ZIP (the explorer's "ZIP Download")."""
        status, answer = self.request("GET", f"{self.base}/databanks/{databank_id}/download")
        if status == 403:
            raise PlatformError("The platform says you are not allowed to download this dataset.")
        if status == 404:
            raise PlatformError("The file server has no ZIP for this dataset. Check the dataset ID.")
        link = (answer.get("data") or {}).get("downloadUrl") if isinstance(answer, dict) else None
        if status != 200 or not link:
            raise PlatformError(f"The file server did not give a ZIP download link (HTTP {status}).")
        return link


def choose_file(files, wanted_key):
    """The file to download: the one asked for, or the only one."""
    if not files:
        raise PlatformError(
            "The dataset has no files on the file server. Check the dataset ID: "
            "a dataset can exist on the platform without its files being stored there."
        )
    if wanted_key:
        wanted = wanted_key.strip().lstrip("/")
        for item in files:
            if item["key"] == wanted:
                return item
        names = ", ".join(item["key"] for item in files[:10])
        raise PlatformError(f"No file '{wanted}' in the dataset. Files found: {names}")
    if len(files) > 1:
        names = ", ".join(item["key"] for item in files[:10])
        more = f" (and {len(files) - 10} more)" if len(files) > 10 else ""
        raise PlatformError(
            f"The dataset has {len(files)} files, so say which one to take in 'File path in the dataset' (or use * to download all of them). "
            f"Files found: {names}{more}"
        )
    return files[0]


def open_zip(path):
    """Open the dataset ZIP; returns (archive, {file name: ZipInfo}). Folder entries are left out."""
    try:
        archive = zipfile.ZipFile(path)
    except (zipfile.BadZipFile, OSError) as error:
        raise PlatformError("The platform's ZIP download could not be opened as a ZIP file.") from error
    members = {info.filename: info for info in archive.infolist() if not info.is_dir() and info.filename}
    return archive, members


def unpack_member(archive, info, destination):
    """Copy one ZIP member to `destination`; returns its size. Only our own `destination` is written
    (the member's own path is never used), and the real size is checked while copying, not just the declared one."""
    size = 0
    try:
        with archive.open(info) as source, open(destination, "wb") as out:
            while True:
                chunk = source.read(1024 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                if size > MAX_DOWNLOAD_BYTES:
                    raise PlatformError("The files in the ZIP are larger than 2 GB, which this node does not unpack.")
                out.write(chunk)
    except (zipfile.BadZipFile, RuntimeError, NotImplementedError, OSError) as error:
        raise PlatformError(f"The file '{info.filename}' could not be unpacked from the ZIP ({error}).") from error
    return size


def download(link, destination):
    """Stream the (temporary, pre-signed) link to a local file; returns the size in bytes."""
    request = urllib.request.Request(link, method="GET")
    size = 0
    try:
        with urllib.request.urlopen(request, timeout=120) as response, open(destination, "wb") as out:
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                if size > MAX_DOWNLOAD_BYTES:
                    raise PlatformError("The file is larger than 2 GB, which this node does not load.")
                out.write(chunk)
    except urllib.error.HTTPError as error:
        raise PlatformError(f"The download link did not work (HTTP {error.code}); it may have expired.") from error
    except urllib.error.URLError as error:
        raise PlatformError(f"Could not download the file: {error.reason}") from error
    return size


def looks_like_geojson(path):
    """True when the start of a .json file says it is a GeoJSON FeatureCollection or Feature."""
    with open(path, "rb") as handle:
        head = handle.read(4096).decode("utf-8", errors="ignore")
    return '"FeatureCollection"' in head or ('"Feature"' in head and '"geometry"' in head)


def feature_to_row(feature):
    """One GeoJSON feature as one row: its properties as columns plus a `geometry` column that holds
    the shape as GeoJSON text (None when the feature has no shape)."""
    row = dict(feature.get("properties") or {})
    if "geometry" in row:
        row["properties_geometry"] = row.pop("geometry")
    geometry = feature.get("geometry")
    row["geometry"] = json.dumps(geometry, separators=(",", ":")) if geometry is not None else None
    return row


def geojson_to_rows(source, destination):
    """Turn a GeoJSON file into one JSON line per feature: the feature's properties as columns
    plus a `geometry` column that holds the shape as GeoJSON text."""
    if os.path.getsize(source) > MAX_GEOJSON_BYTES:
        raise PlatformError("This GeoJSON file is larger than 500 MB, which this node does not load.")
    try:
        with open(source, encoding="utf-8-sig") as handle:
            document = json.load(handle)
    except ValueError as error:
        raise PlatformError(f"The file is not valid GeoJSON: {error}") from error
    kind = document.get("type") if isinstance(document, dict) else None
    if kind == "FeatureCollection":
        features = document.get("features") or []
    elif kind == "Feature":
        features = [document]
    else:
        raise PlatformError("The file is not a GeoJSON FeatureCollection or Feature.")
    with open(destination, "w", encoding="utf-8") as out:
        for feature in features:
            if not isinstance(feature, dict):
                continue
            out.write(json.dumps(feature_to_row(feature)) + "\n")
    return len(features)


def load_spatial(connection):
    """Load DuckDB's spatial add-on (installed into the image at build time)."""
    try:
        if os.path.isdir(SPATIAL_EXTENSION_DIR):
            connection.execute(f"SET extension_directory='{SPATIAL_EXTENSION_DIR}'")
        connection.execute("LOAD spatial")
    except duckdb.Error:
        try:
            connection.execute("INSTALL spatial")
            connection.execute("LOAD spatial")
        except duckdb.Error as error:
            raise PlatformError(f"GeoPackage support is not available in this image: {error}") from error


def _quote(name):
    return '"' + name.replace('"', '""') + '"'


def gpkg_to_parquet(connection, source, layer, destination):
    """Write one GeoPackage layer as Parquet: attribute columns as they are, plus a `geometry` column
    holding the shape as GeoJSON text in WGS84 (longitude, latitude), like the GeoJSON files."""
    load_spatial(connection)
    escaped = source.replace("'", "''")
    try:
        row = connection.execute(f"SELECT layers FROM ST_Read_Meta('{escaped}')").fetchone()
    except duckdb.Error as error:
        raise PlatformError(f"The file could not be read as a GeoPackage: {error}") from error
    if row is None:
        raise PlatformError("The file could not be read as a GeoPackage.")
    layers = row[0] or []
    names = [item["name"] for item in layers]
    if not names:
        raise PlatformError("The GeoPackage has no layers.")
    if layer:
        if layer not in names:
            raise PlatformError(f"No layer '{layer}' in the GeoPackage. Layers found: {', '.join(names)}")
    elif len(names) > 1:
        raise PlatformError(
            f"The GeoPackage has {len(names)} layers, so say which one to take in 'Layer name'. "
            f"Layers found: {', '.join(names)}"
        )
    else:
        layer = names[0]
    info = next(item for item in layers if item["name"] == layer)
    fields = info.get("geometry_fields") or []
    escaped_layer = layer.replace("'", "''")
    escaped_destination = destination.replace("'", "''")
    read = f"ST_Read('{escaped}', layer='{escaped_layer}')"
    if fields:
        geometry_column = fields[0]["name"]
        crs = fields[0].get("crs") or {}
        code = f"{crs.get('auth_name')}:{crs.get('auth_code')}" if crs.get("auth_code") else None
        shape = _quote(geometry_column)
        if code and code not in ("EPSG:4326", "OGC:CRS84"):
            log(f"Converting the shapes from {code} to WGS84")
            shape = f"ST_Transform({shape}, '{code}', 'EPSG:4326', always_xy := true)"
        elif not code:
            log("The layer has no coordinate system recorded; assuming the coordinates are already longitude, latitude")
        query = f"SELECT * EXCLUDE ({_quote(geometry_column)}), ST_AsGeoJSON({shape}) AS geometry FROM {read}"
    else:
        query = f"SELECT * FROM {read}"
    try:
        connection.execute(f"COPY ({query}) TO '{escaped_destination}' (FORMAT PARQUET)")
    except duckdb.Error as error:
        raise PlatformError(f"The GeoPackage layer could not be converted: {error}") from error


def select_files(files, pattern):
    """The files a pattern matches: `*` and `?` work, a pattern ending in `/` means a folder, empty means all."""
    if not pattern:
        return list(files)
    wanted = pattern.strip().lstrip("/")
    if wanted.endswith("/"):
        return [item for item in files if item["key"].startswith(wanted)]
    return [item for item in files if fnmatch.fnmatchcase(item["key"], wanted)]


def pick_file_for_next_nodes(chosen, wanted):
    """Which of the downloaded files the next nodes read: the only one, or the one named in the settings."""
    wanted = (wanted or "").strip().lstrip("/")
    if wanted:
        exact = [item for item in chosen if item["key"] == wanted]
        # A bare file name is enough when it is unambiguous among the downloaded files.
        by_name = [item for item in chosen if item["key"].rsplit("/", 1)[-1] == wanted]
        found = exact or (by_name if len(by_name) == 1 else [])
        if found:
            return found[0]
        names = ", ".join(item["key"] for item in chosen[:10])
        more = f" (and {len(chosen) - 10} more)" if len(chosen) > 10 else ""
        raise PlatformError(f"'File for the next nodes' is '{wanted}', which is not one of the downloaded files. Files: {names}{more}")
    if len(chosen) == 1:
        return chosen[0]
    names = ", ".join(item["key"] for item in chosen[:10])
    more = f" (and {len(chosen) - 10} more)" if len(chosen) > 10 else ""
    raise PlatformError(
        f"{len(chosen)} files will be downloaded. Say which one the next nodes should use in 'File for the next nodes'. "
        f"Files: {names}{more}"
    )


def safe_relative_path(key):
    """A dataset file path made safe to use as a path inside our own folder (no leading slash, no '..')."""
    parts = [part.strip() for part in key.replace("\\", "/").split("/")]
    parts = [part for part in parts if part not in ("", ".")]
    if not parts or ".." in parts:
        raise PlatformError(f"The file name '{key}' cannot be stored.")
    # The storage refuses two dots in a row anywhere in a path, so a name like "report..csv" is stored as "report_csv".
    return "/".join(part.replace("..", "_") for part in parts)


def _number(config, name, default):
    try:
        return int(float(config.get(name)))
    except (TypeError, ValueError):
        return default


def to_parquet(source, extension, destination, layer=None, uuid_as_text=False):
    """Write `source` as Parquet at `destination`; returns the row count.
    `uuid_as_text`: keep text that looks like a UUID as text (DuckDB would turn such a column into a UUID type,
    which other tools read as raw bytes)."""
    if extension == ".gpkg":
        connection = duckdb.connect()
        try:
            gpkg_to_parquet(connection, source, layer, destination)
            return connection.execute(
                f"SELECT COUNT(*) FROM read_parquet('{destination.replace(chr(39), chr(39) * 2)}')"
            ).fetchone()[0]
        finally:
            connection.close()
    if extension == ".json" and looks_like_geojson(source):
        extension = ".geojson"  # GeoJSON saved with a plain .json name
    if extension == ".geojson":
        lines = source + ".rows.jsonl"
        if geojson_to_rows(source, lines) == 0:
            raise PlatformError("The GeoJSON file has no features.")
        source, extension = lines, ".jsonl"
    if extension == ".parquet":
        shutil.copyfile(source, destination)
        reader = "read_parquet"
    elif extension == ".csv":
        reader = "read_csv_auto"
    elif extension in (".json", ".jsonl", ".ndjson"):
        reader = "read_json_auto"
    else:
        raise PlatformError(
            f"Files of type '{extension or 'unknown'}' are not supported yet. "
            f"Supported: {', '.join(SUPPORTED_EXTENSIONS)}."
        )
    connection = duckdb.connect()
    try:
        escaped_source = source.replace("'", "''")
        if extension != ".parquet":
            escaped_destination = destination.replace("'", "''")
            try:
                options = ", sample_size=-1" if reader == "read_json_auto" else ""
                columns = "*"
                if uuid_as_text:
                    described = connection.execute(f"DESCRIBE SELECT * FROM {reader}('{escaped_source}'{options})").fetchall()
                    uuids = [row[0] for row in described if row[1] == "UUID"]
                    if uuids:
                        columns = "* REPLACE (" + ", ".join(f"CAST({_quote(name)} AS VARCHAR) AS {_quote(name)}" for name in uuids) + ")"
                connection.execute(
                    f"COPY (SELECT {columns} FROM {reader}('{escaped_source}'{options})) TO '{escaped_destination}' (FORMAT PARQUET)"
                )
            except duckdb.Error as error:
                raise PlatformError(f"The file could not be read as {extension[1:].upper()}: {error}") from error
        escaped_destination = destination.replace("'", "''")
        return connection.execute(f"SELECT COUNT(*) FROM read_parquet('{escaped_destination}')").fetchone()[0]
    finally:
        connection.close()


def _text(config, name, default=""):
    return str(config.get(name) or default).strip()


def _flag(config, name):
    """A yes/no setting (the form gives true/false; a pipeline file may give text)."""
    value = config.get(name)
    return value is True or str(value).strip().lower() in ("true", "1", "yes")


# ---- the data APIs: records (NGSI-LD) and map features (OGC) -------------------------------------------------


class TooLarge(PlatformError):
    """A time window holds too many records to return in one go. `total` is the record count the platform announced, if it did."""

    def __init__(self, message, total=None):
        super().__init__(message)
        self.total = total


def error_text(answer):
    """The server's own explanation of an error, trimmed. The platform uses detail / description / message / title."""
    if not isinstance(answer, dict):
        return ""
    for key in ("detail", "description", "message", "title", "error"):
        value = answer.get(key)
        if isinstance(value, dict):
            value = value.get("message")
        if isinstance(value, str) and value.strip():
            return value.strip()[:300]
    return ""


def check_status(status, answer, what):
    """Turn an error answer from a data API into a message the user can act on."""
    if 200 <= status < 300:
        return
    reason = error_text(answer)
    suffix = f": {reason}" if reason else ""
    if status == 401:
        raise PlatformError(
            f"The platform did not accept your login for {what} (HTTP 401){suffix}. "
            "Check the username and password secrets hold your own platform login."
        )
    if status == 403:
        raise PlatformError(
            f"The platform says you are not allowed to read {what}{suffix}. "
            "If the dataset needs approval, request access on its page first."
        )
    if status == 404:
        raise PlatformError(
            f"The platform could not find {what} for this dataset (HTTP 404){suffix}. Check the dataset ID, and that the dataset "
            "offers this way of reading it (records need an NGSI-LD dataset, map features an OGC one)."
        )
    raise PlatformError(f"The platform could not give {what} (HTTP {status}){suffix}.")


def is_no_data(status, answer):
    """The platform answers an empty window or a page past the end with an error that says "no data"."""
    return status in (400, 404) and "no data" in error_text(answer).lower()


def is_too_large(status, answer):
    return status == 400 and "too large" in error_text(answer).lower()


def rows_per_request_cap(status, answer):
    """Each map dataset has its own limit on rows per request (10, 100 or 10000 seen). When more is asked, the
    platform refuses and says the most it allows ("... parameter limit ... value should be <= 100.0"). Returns that."""
    found = re.search(r"\blimit\b.*?<=\s*(\d+)", error_text(answer), re.IGNORECASE) if status == 400 else None
    return int(found.group(1)) if found else None


def is_window_error(status, answer):
    """The platform's search engine refusing to go past its paging limit shows up as a 500 "all shards failed"."""
    text = error_text(answer).lower()
    return status == 500 and ("all shards failed" in text or "result window" in text)


LIST_KEYS = ("results", "result", "data", "items", "entities", "records", "features")


def _find_list(value, depth=0):
    if isinstance(value, list):
        return value
    if isinstance(value, dict) and depth < 2:
        for key in LIST_KEYS:
            if key in value:
                found = _find_list(value[key], depth + 1)
                if found is not None:
                    return found
        lists = [item for item in value.values() if isinstance(item, list)]
        if len(lists) == 1:
            return lists[0]
    return None


def rows_from_answer(answer):
    """The records in a data API answer. The platform's own sample code reads them from `results` in one place
    and from `result` in another, so both are accepted, and so is a bare list."""
    found = _find_list(answer)
    if found is None:
        keys = ", ".join(sorted(answer)) if isinstance(answer, dict) and answer else "nothing"
        raise PlatformError(f"Could not find the records in the platform's answer (it holds: {keys}).")
    return [row if isinstance(row, dict) else {"value": row} for row in found]


def total_pages(answer):
    info = answer.get("paginationInfo") if isinstance(answer, dict) else None
    value = info.get("totalPages") if isinstance(info, dict) else None
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def total_count(answer):
    """How many records the platform says match (paginationInfo.totalCount), or None."""
    info = answer.get("paginationInfo") if isinstance(answer, dict) else None
    value = info.get("totalCount") if isinstance(info, dict) else None
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def fingerprint(rows):
    return hashlib.sha1(json.dumps(rows, sort_keys=True, default=str).encode()).hexdigest()


class RowSink:
    """Writes rows to a JSON-lines file as they arrive, so a big dataset never has to sit in memory."""

    def __init__(self, path, limit, noun):
        self.path, self.limit, self.noun, self.count = path, limit, noun, 0
        self._out = None

    def __enter__(self):
        self._out = open(self.path, "w", encoding="utf-8")
        return self

    def __exit__(self, *_):
        self._out.close()
        return False

    def add(self, rows):
        for row in rows:
            self._out.write(json.dumps(row, default=str) + "\n")
        self.count += len(rows)
        if self.count > self.limit:
            raise PlatformError(
                f"The request returns more than {self.limit} {self.noun}. Narrow it (dates, filter or map box), "
                "or raise 'Records and Map features: most rows to fetch'."
            )


def read_pages(fetch_page, sink, what, page_size):
    """Read one result set page by page into `sink`; returns how many pages held rows.

    The platform will not page past its RESULT_WINDOW-th record. So the deepest page it will give is asked for
    first: when it holds rows the set is too big, and TooLarge is raised BEFORE anything is written, so the
    caller can cut the set into smaller ones. TooLarge is also raised when the platform itself says "too large"."""
    last = max(1, RESULT_WINDOW // page_size)  # the deepest page the platform will give
    status, answer = fetch_page(1)
    if is_no_data(status, answer):
        log(f"The platform says: {error_text(answer)}")
        return 0
    if is_too_large(status, answer) or is_window_error(status, answer):
        raise TooLarge(error_text(answer))
    check_status(status, answer, what)
    first = rows_from_answer(answer)
    if not first:
        return 0
    pages = total_pages(answer)
    if pages is not None and pages > last:
        raise TooLarge(f"more than {last * page_size} records", total_count(answer))
    final = pages
    if pages is None:
        if last > 1:
            status, answer = fetch_page(last)
            if is_too_large(status, answer) or is_window_error(status, answer):
                raise TooLarge(error_text(answer))
            if not is_no_data(status, answer):
                check_status(status, answer, what)
                deep = rows_from_answer(answer)
                if deep and fingerprint(deep) == fingerprint(first):
                    log("The platform sent the same page again; stopping here")
                    sink.add(first)
                    return 1
                if deep:
                    raise TooLarge(f"more than {(last - 1) * page_size} records", total_count(answer))
        final = last - 1 if last > 1 else 1  # the deepest page is known to be empty (or is the only one)
    sink.add(first)
    previous, used = fingerprint(first), 1
    for page in range(2, final + 1):
        status, answer = fetch_page(page)
        if is_no_data(status, answer):
            break
        check_status(status, answer, what)
        rows = rows_from_answer(answer)
        if not rows:
            break
        current = fingerprint(rows)
        if current == previous:
            log("The platform sent the same page again; stopping here")
            break
        previous = current
        sink.add(rows)
        used += 1
        if used % 20 == 0:
            log(f"Read {used} page(s), {sink.count} record(s) so far")
    return used


def parse_when(text, label, end_of_day=False):
    """A time typed by the user: 2026-02-01, 2026-02-01T09:30:00, with or without +05:30 / +0530 / Z.
    Without a time zone, India time is assumed. A date alone means the start of that day (or its end, for an end time)."""
    value = (text or "").strip()
    shown = value
    if re.match(r"^\d{4}-\d\d-\d\d \d", value):
        value = value.replace(" ", "T", 1)
    if value[-1:] in ("Z", "z"):
        value = value[:-1] + "+00:00"
    value = re.sub(r"([+-]\d\d)(\d\d)$", r"\1:\2", value) if "T" in value else value
    try:
        moment = datetime.fromisoformat(value)
    except ValueError as error:
        raise PlatformError(
            f"'{label}' is not a date or time I can read: '{shown}'. Use for example 2026-02-01 or 2026-02-01T09:30:00+05:30."
        ) from error
    if len(value) == 10 and end_of_day:
        moment = moment.replace(hour=23, minute=59, second=59)
    return moment if moment.tzinfo else moment.replace(tzinfo=INDIA)


def for_search(moment):
    """How the search call writes a time: 2026-02-19T09:15:27+05:30. The explorer's example shows +0530 but the
    platform refuses that ("expected for example 2021-09-10T00:00:00+05:30")."""
    return moment.isoformat(timespec="seconds")


def for_query(moment):
    """How the complex query writes a time: UTC, 2026-02-19T03:45:27Z (as in the API Explorer's example)."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _dataset_path(databank_id):
    return urllib.parse.quote(databank_id, safe="")


def fetch_all_records(session, data_url, databank_id, time_field, page_size, sink):
    """Get All data with pagination. A dataset with more records than the platform pages through in one go is
    read in time windows instead (the same as asking for 'between' a very wide period)."""
    url = f"{data_url}/ngsi-ld/v2/entities/{_dataset_path(databank_id)}"
    log("Reading all the records, page by page")
    try:
        return read_pages(
            lambda page: session.request("GET", f"{url}?{urllib.parse.urlencode({'page': page, 'size': page_size})}"),
            sink,
            "the records",
            page_size,
        )
    except TooLarge as error:
        total = f" The platform says it holds {error.total} records." if error.total is not None else ""
        log(
            f"The dataset has more records than the platform pages through in one request ({error}).{total} "
            f"Reading it in time windows instead, using the time field '{time_field}'"
        )
        everything = datetime(1900, 1, 1, tzinfo=INDIA)
        pages = fetch_between(
            session, data_url, databank_id, time_field, everything, datetime.now(timezone.utc) + timedelta(days=1), page_size, sink
        )
        if error.total is not None and sink.count < error.total:
            raise PlatformError(
                f"The platform says it holds {error.total} records, but only {sink.count} could be read. "
                f"The others probably have no '{time_field}' or a time before 1900, so they cannot be reached by time window."
            )
        return pages


def fetch_between(session, data_url, databank_id, time_field, start, end, page_size, sink, depth=0):
    """Query for data between two dates. When the platform says the window holds too many records (or more than it
    pages through), the window is cut in half and each half is read on its own. Times are whole seconds, so the
    second half starts one second after the middle."""
    url = f"{data_url}/ngsi-ld/v2/entities/{_dataset_path(databank_id)}/search"
    body = {
        "searchCriteria": [
            {"searchType": "betweenTemporal", "field": time_field, "values": [for_search(start), for_search(end)]}
        ]
    }
    if depth == 0:
        log(f"Reading the records from {for_search(start)} to {for_search(end)}")
    before = sink.count
    try:
        used = read_pages(
            lambda page: session.request("POST", f"{url}?{urllib.parse.urlencode({'page': page, 'size': page_size})}", body),
            sink,
            "the records between the two dates",
            page_size,
        )
        if used and depth:
            log(f"{sink.count} record(s) read so far")
        return used
    except TooLarge as error:
        seconds = int((end - start).total_seconds())
        if depth >= MAX_SPLITS or seconds < 2:
            raise PlatformError(f"The platform says even a very short time window holds too many records ({error}).") from error
        middle = start + timedelta(seconds=seconds // 2)
        if depth == 0:
            log("That is too many records for one request; reading the two halves of the period separately, and cutting further where needed")
        first = fetch_between(session, data_url, databank_id, time_field, start, middle, page_size, sink, depth + 1)
        second = fetch_between(
            session, data_url, databank_id, time_field, middle + timedelta(seconds=1), end, page_size, sink, depth + 1
        )
        if depth == 0 and error.total is not None and sink.count - before < error.total:
            raise PlatformError(
                f"The platform says {error.total} records match, but only {sink.count - before} could be read "
                "(a record whose time falls between two of the windows may have been missed)."
            )
        return first + second


def read_complex_piece(session, url, body, time_field, start, end, page_size, sink, depth=0):
    """One period of a complex query, page after page (`limit` and `offset`). The rows of a piece are kept until the piece
    is complete, so that a piece the platform cannot page through completely can be cut in half without reading anything twice."""
    piece = dict(body)
    piece["temporalQ"] = {"timerel": "between", "timeAt": for_query(start), "endTimeAt": for_query(end), "timeproperty": time_field}
    collected, offset, previous = [], 0, None
    for _ in range(MAX_PAGES):
        status, answer = session.request("POST", f"{url}?{urllib.parse.urlencode({'limit': page_size, 'offset': offset})}", piece)
        if is_no_data(status, answer):
            break
        if is_too_large(status, answer) or is_window_error(status, answer):
            seconds = int((end - start).total_seconds())
            if depth >= MAX_SPLITS or seconds < 2:
                raise PlatformError(f"The platform says even a very short time window holds too many records ({error_text(answer)}).")
            middle = start + timedelta(seconds=seconds // 2)
            first = read_complex_piece(session, url, body, time_field, start, middle, page_size, sink, depth + 1)
            return first + read_complex_piece(session, url, body, time_field, middle + timedelta(seconds=1), end, page_size, sink, depth + 1)
        check_status(status, answer, "the complex query")
        rows = rows_from_answer(answer)
        if not rows:
            break
        current = fingerprint(rows)
        if current == previous:
            log("The platform sent the same page again; stopping here")
            break
        previous = current
        collected.extend(rows)
        # The platform may send fewer rows than asked for, so only a page shorter than its own default (100) is surely the last.
        if len(rows) < min(page_size, COMPLEX_DEFAULT_LIMIT):
            break
        offset += len(rows)
    sink.add(collected)
    return 1 if collected else 0


def fetch_complex(session, data_url, databank_id, time_field, start, end, query, pick, page_size, sink):
    """Complex Query with filter for data between a given dates. The platform answers one period of less than 20 days at a
    time, so a longer period is read in pieces of 20 days, each one page after page."""
    url = f"{data_url}/ngsi-ld/v1/temporal/entityOperations/query"
    body = {"type": "Query", "entities": [{"id": databank_id}]}
    if query:
        body["q"] = query
    if pick:
        body["pick"] = pick
    step = timedelta(days=COMPLEX_DAYS)
    pieces = max(1, math.ceil(((end - start).total_seconds() + 1) / step.total_seconds()))
    if pieces > MAX_COMPLEX_PIECES:
        raise PlatformError(
            f"A complex query is read in pieces of {COMPLEX_DAYS} days, and this period needs {pieces} of them "
            f"(at most {MAX_COMPLEX_PIECES}). Use a shorter period, or 'Records between two dates', which has no such limit."
        )
    log(
        "Running the complex query" + (f" with the filter '{query}'" if query else "")
        + (f". The platform answers at most {COMPLEX_DAYS} days at a time, so the period is read in {pieces} pieces" if pieces > 1 else "")
    )
    used = 0
    for index in range(pieces):
        first = start + index * step
        last = min(end, first + step - timedelta(seconds=1))
        used += read_complex_piece(session, url, body, time_field, first, last, page_size, sink)
        if pieces > 1 and (index + 1) % 50 == 0:
            log(f"Read {index + 1} of {pieces} pieces, {sink.count} record(s) so far")
    if sink.count == 0:
        log(
            f"The platform answered the complex query with no records for {'any of the ' + str(pieces) + ' pieces' if pieces > 1 else 'this period'}. "
            "Check the filter (one condition such as Rainfall_mm>5), the dates and the time field"
        )
    return used


def parse_bbox(text):
    """A map box typed as four numbers (west, south, east, north); returns it as the text the API wants, or None."""
    value = (text or "").strip()
    if not value:
        return None
    parts = [part for part in re.split(r"[,\s]+", value) if part]
    problem = "'Map box' needs four numbers: west, south, east, north, for example 74.5,12.0,76.5,13.5."
    if len(parts) != 4:
        raise PlatformError(problem)
    try:
        numbers = [float(part) for part in parts]
    except ValueError as error:
        raise PlatformError(problem) from error
    if not all(math.isfinite(number) for number in numbers):
        raise PlatformError(problem)
    if numbers[1] > numbers[3]:
        raise PlatformError("'Map box': the south value (second number) must not be bigger than the north value (fourth number).")
    return ",".join(parts)


def next_link(answer, current_url, data_url):
    """The "next page" link of a features answer, only when it points at the same server we are talking to
    (the login token is never sent anywhere else)."""
    links = answer.get("links") if isinstance(answer, dict) else None
    allowed = urllib.parse.urlparse(data_url)
    for link in links if isinstance(links, list) else []:
        if isinstance(link, dict) and link.get("rel") == "next" and isinstance(link.get("href"), str):
            target = urllib.parse.urljoin(current_url, link["href"])
            parsed = urllib.parse.urlparse(target)
            if parsed.scheme == allowed.scheme and parsed.netloc == allowed.netloc:
                return target
    return None


def fetch_features(session, data_url, databank_id, bbox, bbox_crs, page_size, sink):
    """OGC Features: every feature of the collection, or only those inside the map box."""
    url = f"{data_url}/geoserver/collections/{_dataset_path(databank_id)}/items"
    params = {"limit": page_size}
    if bbox:
        params["bbox"] = bbox
        params["bbox-crs"] = bbox_crs
    target = f"{url}?{urllib.parse.urlencode(params)}"
    previous, matched, pages, offset = None, None, 0, 0
    log("Reading the map features" + (f" inside the box {bbox}" if bbox else ""))
    for _ in range(MAX_PAGES):
        status, answer = session.request("GET", target)
        cap = rows_per_request_cap(status, answer)
        if cap and cap < params["limit"]:
            log(f"This dataset allows at most {cap} features per request, so the node asks for {cap} at a time")
            params["limit"] = cap
            target = f"{url}?{urllib.parse.urlencode(params)}"
            continue
        check_status(status, answer, "the map features")
        features = answer.get("features") if isinstance(answer, dict) else None
        if not isinstance(features, list):
            raise PlatformError("The platform's answer is not a GeoJSON FeatureCollection, so there are no map features to read.")
        features = [item for item in features if isinstance(item, dict)]
        if isinstance(answer.get("numberMatched"), int) and not isinstance(answer.get("numberMatched"), bool):
            matched = answer["numberMatched"]
        if not features:
            break
        current = fingerprint(features)
        if current == previous:
            log("The platform sent the same page again; stopping here")
            break
        previous = current
        if not pages and matched is not None:
            if matched > sink.limit:  # say so now, not after reading hundreds of thousands of features
                raise PlatformError(
                    f"The request returns more than {sink.limit} features ({matched} in all). "
                    "Read a part of it with a map box, or raise 'Records and Map features: most rows to fetch'."
                )
            requests = math.ceil(matched / len(features))
            if requests > 100:
                log(f"{matched} features at {len(features)} per request is about {requests} requests, so this takes a while; a map box makes it quicker")
        sink.add([feature_to_row(item) for item in features])
        pages += 1
        offset += len(features)
        if pages % 20 == 0:
            log(f"Read {pages} page(s), {sink.count} feature(s) so far")
        if matched is not None and sink.count >= matched:
            break
        # The platform's own "next" link when it has one, else the next slice by position (the platform counts from 1).
        target = next_link(answer, target, data_url) or f"{url}?{urllib.parse.urlencode({**params, 'offset': offset + 1})}"
    else:
        raise PlatformError(f"Stopped after {MAX_PAGES} pages without reaching the end of the map features.")
    if matched is not None and sink.count < matched:
        raise PlatformError(
            f"The platform says {matched} features match, but only {sink.count} could be read. "
            "Try a smaller 'Rows per request', or a map box."
        )
    return pages


# ---- the three ways of reading a dataset ---------------------------------------------------------------------


def catalogue_items(answer):
    """The datasets in a catalogue answer."""
    result = (answer.get("result") or answer.get("results")) if isinstance(answer, dict) else None
    return [item for item in result if isinstance(item, dict) and item.get("id")] if isinstance(result, list) else []


def dataset_line(item):
    kind = item.get("fileFormat")
    return f"{item.get('name') or item.get('label') or '(no name)'} — {item['id']}" + (f" ({kind})" if kind else "")


def find_dataset(session, data_url, words):
    """The platform's dataset search: the one dataset that `words` means. A dataset named exactly like that wins (the
    search also matches single words, so a full name brings many others with it); else the only match; else the
    matches are listed so that one can be picked."""
    log(f"Searching the platform's dataset catalogue for '{words}'")
    body = {"q": words, "searchCriteria": [{"searchType": "term", "field": "type", "values": [DATASET_TYPE]}]}
    status, answer = session.request("POST", f"{data_url}{CATALOGUE_PATH}/search?page=1&size={SEARCH_SIZE}", body)
    if not is_no_data(status, answer):
        check_status(status, answer, "the dataset search")
    items = catalogue_items(answer)
    wanted = " ".join(words.split()).casefold()
    exact = [
        item for item in items
        if wanted in (" ".join(str(item.get(key) or "").split()).casefold() for key in ("name", "label"))
    ]
    total = total_count(answer) or len(items)
    if len(exact) == 1 or (not exact and len(items) == 1 and total == 1):
        chosen = (exact or items)[0]
        log(f"Found the dataset: {dataset_line(chosen)}")
        return chosen["id"]
    if not items:
        raise PlatformError(f"No dataset on the platform matches '{words}'. Try another word, or put the ID in 'Dataset (databank) ID'.")
    choices = exact if len(exact) > 1 else items
    shown = choices[:10]
    for item in shown:
        log(f"  match: {dataset_line(item)}")
    raise PlatformError(
        f"{total} datasets match '{words}', so the node does not know which one you mean. Copy one ID into 'Dataset (databank) ID', "
        "or type its full name: " + "; ".join(dataset_line(item) for item in shown) + ("; ..." if total > len(shown) else "")
    )


def dataset_record(session, data_url, databank_id):
    """The dataset's catalogue record, or None. It is only used to give hints and to spot gateway datasets, so
    not being able to read it never stops the run."""
    try:
        status, answer = session.request("GET", f"{data_url}{CATALOGUE_PATH}/item?{urllib.parse.urlencode({'id': databank_id})}")
    except PlatformError as error:
        log(f"Could not read the dataset's catalogue record ({error}); carrying on without it")
        return None
    items = catalogue_items(answer) if status == 200 else []
    return items[0] if items else None


def offered_modes(record):
    """(which ways of reading the record lists, is it served through the gateway?)."""
    services = record.get("resourceServer") or record.get("resourceServers") or []
    services = services if isinstance(services, list) else [services]
    names = {str(s.get(key) or "").strip().lower() for s in services if isinstance(s, dict) for key in ("type", "name")}
    modes, gateway = set(), any("gateway" in name for name in names)
    if "file" in names:
        modes.add(READ_FILES)
    if any("ogc" in name for name in names):
        modes.add(READ_FEATURES)
    if gateway or names & {"ngsi-ld", "ngsi_ld", "ngsild"}:
        modes.add(READ_RECORDS)
    return modes, gateway


def run_files(ctx, workdir, databank_id, server):
    """Files: download the originals (one by one, or as one ZIP) and pass one of them on as Parquet."""
    pattern = _text(ctx.config, "file_key")
    layer = _text(ctx.config, "layer") or None
    result_path = os.path.join(workdir, "result.parquet")

    archive, members, zip_path = None, {}, os.path.join(workdir, "dataset.zip")
    if _flag(ctx.config, "zip_download"):
        log(f"Asking the platform for dataset {databank_id} as one ZIP")
        zip_bytes = download(server.zip_link(databank_id), zip_path)
        archive, members = open_zip(zip_path)
        files = [{"key": name, "size": info.file_size} for name, info in members.items()]
        log(f"The ZIP ({zip_bytes} bytes) holds {len(files)} file(s)")
        if not files:
            archive.close()
            raise PlatformError("The ZIP of the dataset is empty.")
    else:
        log(f"Listing the files of dataset {databank_id}")
        files = server.list_files(databank_id)
        if len(files) >= LIST_LIMIT:
            log(f"Note: the file server lists at most {LIST_LIMIT} files; there may be more in this dataset")

    try:
        # A pattern ("*", "2026-09-*.parquet") or a folder ("data/") means several files.
        several = any(mark in pattern for mark in "*?") or pattern.endswith("/")
        if several:
            chosen = select_files(files, pattern)
            if not chosen:
                names = ", ".join(item["key"] for item in files[:10]) or "none"
                raise PlatformError(f"No file matches '{pattern}'. Files found: {names}")
            limit = _number(ctx.config, "max_files", DEFAULT_MAX_FILES)
            if len(chosen) > limit:
                raise PlatformError(
                    f"{len(chosen)} files match, which is more than the limit of {limit}. "
                    "Narrow the file pattern, or raise 'Most files to download'."
                )
            chosen.sort(key=lambda item: item["key"])
        else:
            chosen = [choose_file(files, pattern)]

        # Decide which file the next nodes read BEFORE downloading anything, so a missing choice fails fast.
        use = pick_file_for_next_nodes(chosen, _text(ctx.config, "use_file"))
        use_extension = os.path.splitext(use["key"])[1].lower()
        if use_extension not in SUPPORTED_EXTENSIONS:
            raise PlatformError(
                f"Files of type '{use_extension or 'unknown'}' are not supported yet as input for the next nodes. "
                f"Supported: {', '.join(SUPPORTED_EXTENSIONS)}."
            )
        if archive is not None and sum(item["size"] for item in chosen) > MAX_DOWNLOAD_BYTES:
            raise PlatformError("The files in the ZIP are larger than 2 GB together, which this node does not unpack.")

        # The originals go next to this node's output, in a folder of their own.
        output_key = ctx.outputs[0].key
        folder = output_key.rsplit("/", 1)[0] + "/" + ORIGINALS_FOLDER if "/" in output_key else ORIGINALS_FOLDER
        log(f"Saving {len(chosen)} file(s); the originals are kept in your artifacts under '{folder}/'")

        size, use_path = 0, None
        for index, item in enumerate(chosen, start=1):
            key = item["key"]
            raw_path = os.path.join(workdir, f"raw_{index}{os.path.splitext(key)[1].lower()}")
            if archive is not None:
                size += unpack_member(archive, members[key], raw_path)
            else:
                size += download(server.download_link(databank_id, key), raw_path)
            if size > MAX_DOWNLOAD_BYTES:
                raise PlatformError("The files together are larger than 2 GB, which this node does not download.")
            relative = safe_relative_path(key)
            storage.upload_file(f"{folder}/{relative}", raw_path, content_type=mimetypes.guess_type(relative)[0])
            if item is use:
                use_path = raw_path
            else:
                os.remove(raw_path)
            if index % 25 == 0 or index == len(chosen):
                log(f"Saved {index} of {len(chosen)} file(s)")
    finally:
        if archive is not None:
            archive.close()
            if os.path.exists(zip_path):
                os.remove(zip_path)

    try:
        rows = to_parquet(use_path, use_extension, result_path, layer)
    except PlatformError as error:
        raise PlatformError(f"'{use['key']}': {error}") from error
    log(f"'{use['key']}' is the file for the next nodes: {rows} row(s)")
    return {"databankId": databank_id, "file": use["key"], "filesSaved": len(chosen), "folder": folder, "bytes": size, "rows": rows, "zip": archive is not None}


def run_records(ctx, workdir, databank_id, session, data_url):
    """Records: the NGSI-LD data API of a JSON dataset, written as Parquet."""
    query = _text(ctx.config, "records_query", RECORDS_ALL).lower()
    if query not in RECORDS_QUERIES:
        raise PlatformError(f"'Records: which records' must be one of: {', '.join(RECORDS_QUERIES)} (got '{query}').")
    time_field = _text(ctx.config, "time_field", DEFAULT_TIME_FIELD)
    page_size = max(1, min(MAX_PAGE_SIZE, _number(ctx.config, "page_size", DEFAULT_PAGE_SIZE)))
    if page_size > RESULT_WINDOW // 2:
        # Two pages must fit in what the platform pages through, or "is there more?" cannot be answered.
        log(f"Asking for {RESULT_WINDOW // 2} records per request instead of {page_size}: that is the most the platform pages through")
        page_size = RESULT_WINDOW // 2
    limit = _number(ctx.config, "max_records", DEFAULT_MAX_RECORDS)

    start = end = None
    if query != RECORDS_ALL:
        start_text, end_text = _text(ctx.config, "start_time"), _text(ctx.config, "end_time")
        if not start_text or not end_text:
            raise PlatformError("This choice needs both 'Records: start time' and 'Records: end time'.")
        start = parse_when(start_text, "Records: start time")
        end = parse_when(end_text, "Records: end time", end_of_day=True)
        if end < start:
            raise PlatformError("'Records: end time' is earlier than 'Records: start time'.")

    rows_path = os.path.join(workdir, "records.jsonl")
    result_path = os.path.join(workdir, "result.parquet")
    with RowSink(rows_path, limit, "records") as sink:
        if query == RECORDS_ALL:
            pages = fetch_all_records(session, data_url, databank_id, time_field, page_size, sink)
        elif query == RECORDS_BETWEEN:
            pages = fetch_between(session, data_url, databank_id, time_field, start, end, page_size, sink)
        else:
            columns = [part.strip() for part in _text(ctx.config, "pick_fields").split(",") if part.strip()]
            if len(columns) > MAX_PICK:
                raise PlatformError(
                    f"'Records: columns to return' lists {len(columns)} columns, but the platform allows at most {MAX_PICK} in a complex query."
                )
            pages = fetch_complex(
                session, data_url, databank_id, time_field, start, end, _text(ctx.config, "filter_q"), ",".join(columns), page_size, sink
            )
    if sink.count == 0:
        raise PlatformError(
            "The platform returned no records for this request. Check the dataset ID, the dates"
            + (f" and that '{time_field}' is the dataset's time field" if query != RECORDS_ALL else "")
            + "."
        )
    rows = to_parquet(rows_path, ".jsonl", result_path, uuid_as_text=True)
    log(f"{rows} record(s) are the output of this node")
    return {"databankId": databank_id, "mode": READ_RECORDS, "query": query, "pages": pages, "rows": rows}


def run_features(ctx, workdir, databank_id, session, data_url):
    """Map features: the OGC Features API of a GeoPackage dataset, written as Parquet with a `geometry` column."""
    bbox = parse_bbox(_text(ctx.config, "bbox"))
    bbox_crs = _text(ctx.config, "bbox_crs", CRS84)
    page_size = max(1, min(MAX_PAGE_SIZE, _number(ctx.config, "page_size", DEFAULT_PAGE_SIZE)))
    limit = _number(ctx.config, "max_records", DEFAULT_MAX_RECORDS)

    rows_path = os.path.join(workdir, "features.jsonl")
    result_path = os.path.join(workdir, "result.parquet")
    with RowSink(rows_path, limit, "features") as sink:
        pages = fetch_features(session, data_url, databank_id, bbox, bbox_crs, page_size, sink)
    if sink.count == 0:
        raise PlatformError(
            "The platform returned no map features for this request."
            + (" Check that the map box covers the dataset." if bbox else " Check the dataset ID.")
        )
    rows = to_parquet(rows_path, ".jsonl", result_path, uuid_as_text=True)
    log(f"{rows} feature(s) are the output of this node")
    return {"databankId": databank_id, "mode": READ_FEATURES, "boxed": bool(bbox), "pages": pages, "rows": rows}


def handler(ctx: context.NodeContext, workdir: str):
    log(f"Data access node, version {NODE_VERSION}")
    databank_id = _text(ctx.config, "databank_id")
    words = _text(ctx.config, "dataset_name")
    if not databank_id and not words:
        raise PlatformError("'Dataset (databank) ID' is required (or fill in 'Dataset name or keyword' to search for it).")
    mode = _text(ctx.config, "read_mode", READ_FILES).lower()
    if mode not in READ_MODES:
        raise PlatformError(f"'What do you want to read?' must be one of: {', '.join(READ_MODES)} (got '{mode}').")
    username_secret = _text(ctx.config, "username_secret", DEFAULT_USERNAME_SECRET)
    password_secret = _text(ctx.config, "password_secret", DEFAULT_PASSWORD_SECRET)
    token_url = _text(ctx.config, "token_url", DEFAULT_TOKEN_URL)
    file_server = _text(ctx.config, "file_server_url", DEFAULT_FILE_SERVER)
    data_url = _text(ctx.config, "data_server_url", DEFAULT_DATA_SERVER).rstrip("/")

    log(f"Reading the secrets '{username_secret}' and '{password_secret}'")
    # A stray space or line break from copy and paste would make the login fail without being visible.
    username = env.get_secret(username_secret).strip()
    password = env.get_secret(password_secret).rstrip("\r\n")
    if "@" not in username:
        log(f"Note: the secret '{username_secret}' does not look like an email address")

    log(f"Logging in to the platform as the user in '{username_secret}'")
    session = FileServer(file_server, token_url, username, password) if mode == READ_FILES else Session(token_url, username, password)
    if not databank_id:
        databank_id = find_dataset(session, data_url, words)
    elif words:
        log("Both a dataset ID and a name are filled in; using the ID")

    if mode == READ_FILES:
        result = run_files(ctx, workdir, databank_id, session)
    else:
        offered, gateway = set(), False
        record = dataset_record(session, data_url, databank_id)
        if record:
            offered, gateway = offered_modes(record)
            listed = ", ".join(MODE_LABELS[m] for m in READ_MODES if m in offered) or "nothing I recognise"
            log(f"The catalogue says this dataset offers: {listed}")
        missing = bool(offered) and mode not in offered
        if missing:
            log(f"'{MODE_LABELS[mode]}' is not in that list; trying anyway")
        try:
            if mode == READ_RECORDS:
                if gateway:
                    log("This dataset is served through the platform's gateway, so its gateway address is used")
                result = run_records(ctx, workdir, databank_id, session, f"{data_url}/dataplane" + ("/rsp" if gateway else ""))
            else:
                result = run_features(ctx, workdir, databank_id, session, data_url)
        except PlatformError as error:
            if not missing:
                raise
            raise PlatformError(
                f"{error} Note: the platform's catalogue says this dataset offers {listed}, not {MODE_LABELS[mode]}. "
                "Change 'What do you want to read?'."
            ) from error

    result_path = os.path.join(workdir, "result.parquet")
    for out in ctx.outputs:
        log(f"Uploading to {out.path}")
        out.upload_file(result_path)
    return result


if __name__ == "__main__":
    context.run(handler, prefix="[DATA ACCESS]")
