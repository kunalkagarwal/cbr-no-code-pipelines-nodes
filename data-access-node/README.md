# Data Access Node

A source node for the no-code editor (the "data access node"). It logs in to the platform **as you** and
reads a dataset (databank) in the way you choose with **What do you want to read?**, the same three families
of calls as the platform's API Explorer:

| Choice | For | What you can do | Output |
|---|---|---|---|
| **Files** (default) | every dataset | download one file, several (pattern / folder / `*`), or the whole dataset as **one ZIP** | the originals, untouched, in your artifacts; one chosen file as Parquet |
| **Records** | JSON datasets (NGSI-LD data API) | all records page by page, records **between two dates**, or a **complex query** (dates + filter + chosen columns) | the rows as Parquet |
| **Map features** | GeoPackage datasets (OGC Features API) | all features, or only those inside a **map box** | the rows as Parquet, with a `geometry` column of GeoJSON text |

A dataset can offer more than one way (both of the platform's test datasets offer their data API **and**
their files). The settings on the form are labelled **Files**, **Records** or **Map features**; only the ones
for your choice are used, the others are ignored (the editor cannot hide fields yet). Pipelines saved before
this choice existed keep working: they have no choice stored, which means Files.

## Use it

1. In the editor, profile menu → Settings → Secrets, create two secrets (uppercase names):
   - `PLATFORM_USERNAME` – your platform login (email)
   - `PLATFORM_PASSWORD` – your platform password
2. Add the node, then fill in:
   - **Dataset (databank) ID** – the id in the dataset's page address. If you do not have it, leave it empty and use:
   - **Dataset name or keyword** – see *Finding a dataset by name* below.
   - **File path in the dataset** – needed only when the dataset has more than one file. A pattern, a folder or `*` downloads several.
   - **File for the next nodes** – which downloaded file the next nodes work on (for example `people.csv`). Leave it empty when only one file is downloaded; it is required when several are.
3. Run. The originals are saved in your artifacts at
   `<pipeline>/<run time>/<node name>/files/<path in the dataset>`, and the output of the node is
   `result.parquet`, made from the file you chose.

For **Records** and **Map features** the same login is used (the API Explorer sends your normal login token to
those APIs too), and the output is `result.parquet` with one row per record or feature. No file is kept besides it.

**Files, as one ZIP:** choose *Yes* in *Files: get everything as one ZIP*. The node asks for one ZIP of the dataset
(`GET /databanks/{id}/download`), unpacks it, and from there it behaves exactly like the file-by-file mode: the file
path pattern picks files out of the ZIP, the originals are saved the same way, and *File for the next nodes* works the same.
A ZIP that unpacks to more than 2 GB is refused; nothing in it can be written outside the node's own folder.

**Records:**

- *All records*: `GET /dataplane/ngsi-ld/v2/entities/{id}?page=N&size=M`, page after page.
- *Between two dates*: `POST .../entities/{id}/search?page&size` with a `betweenTemporal` search on the dataset's time field
  (default `observationDateTime`).
- **The platform will not page past the 10,000th record of one search** (page 21 of 500 answers HTTP 500, "all shards failed").
  So when a search holds more than that (the platform announces `paginationInfo.totalCount`), the node cuts the period in
  half, again and again, until every piece fits, and reads the pieces one by one. *All records* on a big dataset does the
  same over the whole of time (from 1900 to tomorrow). The node then checks the number of rows against the platform's own
  total and stops with a message if records are missing, instead of handing over a partial table. Checked live on a
  dataset of 33,542 records: all of them came back.
- *Complex query*: `POST /dataplane/ngsi-ld/v1/temporal/entityOperations/query` with a time range (the platform requires
  one), an optional filter and an optional list of columns. What the platform allows, from its own spec and checked live:
  - **One filter condition**: a column, one of `< > <= >= != ==` and a number, for example `Temp_Max_celsius>27`
    (checked: every row that came back was above 27). Two conditions joined with `;` are refused by the platform
    ("Invalid q parameter format"); the node shows that message. Filter on one condition, or read the period and use
    a SQL node for the second one.
  - **Less than 20 days at a time.** A longer period is read by the node in pieces of 20 days (minus one second), one piece
    after the other, and put together. At most 2000 pieces (about 110 years).
  - **Columns to return**: 1 to 5 (the platform's limit); the node refuses more before it asks.
  - The platform sends only **100 rows unless a `limit` is given**, so the node asks `limit` (= *Rows per request*) and `offset`
    page after page, until a page comes back empty. If the platform cannot page that far it says so, and the node cuts the piece in half.
  - The answer is a plain list, not an object with page numbers.
  - Checked live on the Rahuri weather dataset: the same rows as *Records between two dates* for 10 and 90 days, and a request of 1000 rows per page is accepted.
  - The platform does not sort the rows (the first row can be the third day, not the first). Sort in a SQL node if the order matters.
- Dates: `2026-02-01` or `2026-02-01T09:30:00+05:30`; without a time zone India time is used; an end date alone means the end of that day.
  The node sends them as `+05:30` (the platform refuses `+0530`, although the API Explorer's example uses it).
- Text that looks like a UUID (the dataset `id`) is kept as text in the Parquet file, because other tools read the UUID type as raw bytes.
- *Rows per request* (default 1000; at most 5000 is used for records, so that two pages fit in what the platform pages through)
  and *Records and Map features: most rows to fetch* (default 500000, then the node stops with a message).

**Map features:** `GET /geoserver/collections/{id}/items?limit=N`, with `bbox` and `bbox-crs` when a map box
(`west,south,east,north`, longitude and latitude) is given. The platform's own next-page link is followed when it points
at the same server (the login token is never sent anywhere else); otherwise the node pages by position (`offset`, which the
platform counts from 1; it refuses `startIndex`). Checked live: 54 features at 10 per request came back in 6 pages.
**Each map dataset has its own limit on features per request** (10, 100 or 10000 among the public ones). When the node asks
for more, the platform refuses and says the most it allows; the node then asks for that many. A big dataset with a low limit
takes many requests (32,000 features at 10 per request is over 3,000 requests), so a map box is much quicker there.
If the platform announces more features than *most rows to fetch*, the node stops at once with a message.
If the platform announces more features than could be read, the node stops with a message instead of handing over a partial table.

Supported files: CSV, JSON / JSON-lines, GeoJSON, GeoPackage (`.gpkg`) and Parquet. For the map formats each feature becomes
a row and its shape goes into a `geometry` column as GeoJSON text in WGS84 (longitude, latitude); a GeoPackage in another
coordinate system is converted. A GeoPackage with several layers needs the **Layer name** field. Other types give a clear
"not supported yet" error. Files larger than 2 GB are refused (500 MB for one GeoJSON file).

**Many files:** put a pattern (`2026-09-*.parquet`, `data/*.csv`), a folder (`data/`) or `*` (every file)
in the file path. Every matching file is saved untouched in the `files` folder, with its folders from the
dataset kept. Files are **not** combined into one table: name the one the next nodes should read in
**File for the next nodes**. The node checks that choice before downloading anything. **Most files to
download** (default 500) stops runaway selections. Files that cannot be read as a table (images, ...) are
still saved; they just cannot be the file for the next nodes. A file name with two dots in a row
(`report..csv`) is stored as `report_csv`, because the storage does not accept `..`.

## Finding a dataset by name

This is the platform's own dataset search (called "Discovery" in its API description), which is separate from the
API Explorer: `POST /controlplane/iudx/v2/cat/search` with the words in `q`.

- A dataset whose name is exactly what you typed is used. So is the only match, if there is just one.
- If several datasets match, the node stops and lists them (name, ID, format), so that you can copy one ID. It never
  picks one by guessing. The search matches **any** of the words, so a long name brings many others with it; the exact
  name still wins.
- If nothing matches, the node says so.
- If both an ID and a name are filled in, the ID is used.

## When the choice does not fit the dataset

For **Records** and **Map features** the node first reads the dataset's catalogue record
(`GET /controlplane/iudx/v2/cat/item?id=`), which lists the data services the dataset has. If your choice is not in
that list and the call then fails, the message also says what the dataset does offer. If the record cannot be read,
the run carries on without the hint.

## What is covered

The data services listed by the 30 public datasets in the catalogue (checked 30 December 2026):

| Service in the catalogue | Datasets | In this node |
|---|---|---|
| File | 30, but only 11 hold any file | **Files** |
| OGC features | 27 (GeoPackage) | **Map features** |
| NGSI-LD | 3 (JSON) | **Records** |

For the 19 datasets without files, use **Map features**. The files found were JSON, GeoJSON and Parquet; no dataset holds a
`.gpkg` file, so that conversion has only been tested against the stand-in platform. Of the 27 map datasets, two are
restricted (the platform answers 403 until access is approved) and one (`Karnataka_ForestLayer`) is listed in the
catalogue but has no map data on the server (404).

Not covered:

- **Subscriptions** (the platform pushes new data to you). Two of the JSON datasets list them; the API Explorer does not
  offer them, and a node that runs once and finishes is not a place to wait for them.
- **Two or more filter conditions** in one complex query: the platform refuses them.
- **Gateway datasets** (data that stays on another server and is reached through the platform): the node uses their
  `/dataplane/rsp/` address for Records when the catalogue record says "gateway", as the API Explorer does. None of the 30
  datasets is one, so this has only been tested against the stand-in platform.

## What it does

1. Reads the two secrets (the SDK masks their values in the logs).
2. Password login against the platform's login server (`angular-client`, realm `iudx`),
   which returns a token that lasts about 5 minutes. If the token expires mid-run the node
   logs in once more.
3. Files: `POST /v1/databanks/{id}/files` – lists files; `POST /v1/databanks/{id}/files/download`
   – gets a temporary download link; the file is streamed from that link (or `GET /v1/databanks/{id}/download`
   for the ZIP). Records and Map features: the data calls described above.
4. Each original is uploaded as it is, through the editor's storage (the pod holds no storage
   credentials), into the node's `files` folder.
5. The chosen file is converted with DuckDB (CSV / JSON / GeoJSON / GeoPackage; Parquet is kept as it is)
   and uploaded as `result.parquet`.

The password and token are never logged or written to the output.

## Config

| Field | Required | Meaning |
|---|---|---|
| `name` | yes | Node name (snake_case) |
| `databank_id` | this or `dataset_name` | Dataset id |
| `dataset_name` | this or `databank_id` | Name or keyword to look up in the platform's catalogue |
| `read_mode` | no | `files` (default), `records` or `features` |
| `file_key` | no | File path inside the dataset, or a pattern / folder / `*` to download several files |
| `zip_download` | no | Files: get the whole dataset as one ZIP |
| `use_file` | when several files | The downloaded file the next nodes read (full path, or just the name if unambiguous) |
| `max_files` | no | Most files a pattern may download (default 500) |
| `layer` | no | GeoPackage layer name, needed when the file has several |
| `records_query` | no | Records: `all` (default), `between` or `filter` |
| `start_time` / `end_time` | for `between` and `filter` | Records: the period |
| `time_field` | no | Records: the dataset's time column (default `observationDateTime`) |
| `filter_q` / `pick_fields` | no | Records, complex query: one filter condition (`Temp_Max_celsius>27`) and up to 5 columns to keep |
| `bbox` / `bbox_crs` | no | Map features: map box `west,south,east,north`, and its coordinate system (default longitude, latitude) |
| `page_size` / `max_records` | no | Records and Map features: rows per request (default 1000) and the safety limit (default 500000) |
| `username_secret` / `password_secret` | no | Names of the secrets (defaults above) |
| `file_server_url` / `data_server_url` / `token_url` | no | Override the platform addresses (for other deployments) |

## Tests

The tests run against a mock platform (login, file server, NGSI-LD and OGC data APIs, catalogue search, ZIP):

```
cd data-access-node
docker build -t data-access-node:test .
docker run --rm -v "$PWD/tests:/app/tests:ro" data-access-node:test python -m unittest discover -s tests -v
```

## Build on the platform

Images page, new image: repository `https://github.com/pradeep800/pipelines-nodes`, branch `main`,
Dockerfile path `Dockerfile`, Docker context `data-access-node` (the same values as in `image.json`).
Then Nodes page, add node, paste `node.json` and choose that image.
