# openrelik-worker-elasticsearch

OpenRelik worker that exports line-based worker results (JSONL or raw lines) to an Elasticsearch index.

## What this worker does

- Accepts files from upstream workflow workers.
- Reads each line of each JSON lines file (`.jsonl`, `.ndjson`, `.json`). Other files a
  workflow passes on (report zips, TSVs, databases) are passed over and listed in the result.
- Indexes JSON documents (or raw lines as text) into Elasticsearch.
- Adds OpenRelik context fields (`openrelik_workflow_id`, source file/path, line number).

## Configuration

### Environment variables

- `REDIS_URL` (required for Celery)
- `ELASTICSEARCH_URL` (default: `http://elasticsearch:9200`)
- `ELASTICSEARCH_API_KEY` (optional)
- `ELASTICSEARCH_USERNAME` and `ELASTICSEARCH_PASSWORD` (optional basic auth)
- `ELASTICSEARCH_VERIFY_CERTS` (optional, default: `true`)

### Task config

- `index_name` (optional): target Elasticsearch index. When empty, each file goes to the
  index in its bulk action lines (Elasticsearch bulk NDJSON from the UAC, iLEAPP, ALEAPP,
  mac_apt and Dissect workers), else to `<tool>-<input>` from the file's data type and
  name (`ileapp-myphone`), else `openrelik-<file>`.
- `id_field` (optional): JSON field to use as `_id`.
- `parse_json_lines` (optional, default `true`): parse each line as JSON. If disabled, line is indexed as `{ "message": "..." }`.
- `elasticsearch_url` (optional): Elasticsearch URL override per task.
- `auth_mode` (optional): `none`, `api_key`, or `basic`. If omitted, worker auto-detects auth from provided credentials.
- `api_key` (optional): API key override per task (used when `auth_mode=api_key`).
- `username` and `password` (optional): basic auth overrides per task (used when `auth_mode=basic`).
- `verify_certs` (optional, default `true`): enable/disable TLS cert verification per task.

## Local testing

```bash
python -m pip install -e . pytest
pytest
```
