import json
import os
import re
from typing import Any

from elasticsearch import Elasticsearch
from elasticsearch.helpers import streaming_bulk
from openrelik_worker_common.task_utils import create_task_result, get_input_files

from .app import celery

TASK_NAME = "openrelik-worker-elasticsearch.tasks.export"

# Documents per _bulk request, and the most bytes one request may carry.
BULK_CHUNK_SIZE = 1000
BULK_MAX_CHUNK_BYTES = 50 * 1024 * 1024
# How many indexing errors to keep in the task result.
MAX_ERRORS_KEPT = 10
BULK_ACTIONS = {"index", "create"}
# Files the export reads: JSON lines. Other files from the workflow (report zips,
# TSVs, databases) are passed over.
JSON_LINES_EXTENSIONS = (".jsonl", ".ndjson", ".json")

TASK_METADATA = {
    "display_name": "Elasticsearch Export",
    "description": "Export worker output results into an Elasticsearch index.",
    "task_config": [
        {
            "name": "index_name",
            "label": "Elasticsearch index name",
            "description": (
                "Index where documents will be stored. When empty: the index in the"
                " file's bulk action lines (Elasticsearch bulk NDJSON), else"
                " <tool>-<input> from the file, such as ileapp-myphone."
            ),
            "type": "text",
            "required": False,
        },
        {
            "name": "id_field",
            "label": "Document ID field",
            "description": "Optional JSON field to use as Elasticsearch _id.",
            "type": "text",
            "required": False,
        },
        {
            "name": "parse_json_lines",
            "label": "Parse input as JSON lines",
            "description": "If unchecked, each line is indexed as plain text.",
            "type": "checkbox",
            "required": False,
            "value": True,
        },
        {
            "name": "elasticsearch_url",
            "label": "Elasticsearch URL",
            "description": (
                "Optional Elasticsearch instance URL " "(overrides ELASTICSEARCH_URL)."
            ),
            "type": "text",
            "required": False,
        },
        {
            "name": "auth_mode",
            "label": "Auth mode",
            "description": (
                "Optional auth mode: none | api_key | basic. If empty, "
                "worker auto-detects from provided credentials."
            ),
            "type": "text",
            "required": False,
        },
        {
            "name": "api_key",
            "label": "Elasticsearch API key",
            "description": (
                "Optional API key for auth_mode=api_key "
                "(overrides ELASTICSEARCH_API_KEY)."
            ),
            "type": "text",
            "required": False,
        },
        {
            "name": "username",
            "label": "Elasticsearch username",
            "description": (
                "Optional username for auth_mode=basic "
                "(overrides ELASTICSEARCH_USERNAME)."
            ),
            "type": "text",
            "required": False,
        },
        {
            "name": "password",
            "label": "Elasticsearch password",
            "description": (
                "Optional password for auth_mode=basic "
                "(overrides ELASTICSEARCH_PASSWORD)."
            ),
            "type": "text",
            "required": False,
        },
        {
            "name": "verify_certs",
            "label": "Verify TLS certificates",
            "description": "Enable TLS certificate verification (default: true).",
            "type": "checkbox",
            "required": False,
            "value": True,
        },
    ],
}


def _to_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes", "on"}:
            return True
        if normalized in {"0", "false", "no", "off"}:
            return False
    return bool(value)


def _build_es_client(task_config: dict[str, Any]) -> Elasticsearch:
    es_url = (
        task_config.get("elasticsearch_url")
        or os.getenv("ELASTICSEARCH_URL")
        or "http://elasticsearch:9200"
    )
    api_key = task_config.get("api_key") or os.getenv("ELASTICSEARCH_API_KEY")
    username = task_config.get("username") or os.getenv("ELASTICSEARCH_USERNAME")
    password = task_config.get("password") or os.getenv("ELASTICSEARCH_PASSWORD")
    verify_certs = _to_bool(
        task_config.get("verify_certs", os.getenv("ELASTICSEARCH_VERIFY_CERTS")),
        default=True,
    )
    auth_mode = (task_config.get("auth_mode") or "").strip().lower()

    client_kwargs: dict[str, Any] = {"verify_certs": verify_certs}

    if auth_mode and auth_mode not in {"none", "api_key", "basic"}:
        raise RuntimeError("task_config.auth_mode must be one of: none, api_key, basic")

    if auth_mode == "api_key":
        if not api_key:
            raise RuntimeError(
                "task_config.api_key (or ELASTICSEARCH_API_KEY) "
                "is required for auth_mode=api_key"
            )
        client_kwargs["api_key"] = api_key
        return Elasticsearch(es_url, **client_kwargs)

    if auth_mode == "basic":
        if not (username and password):
            raise RuntimeError(
                "task_config.username/task_config.password (or ELASTICSEARCH_USERNAME/ELASTICSEARCH_PASSWORD) "
                "are required for auth_mode=basic"
            )
        client_kwargs["basic_auth"] = (username, password)
        return Elasticsearch(es_url, **client_kwargs)

    # Auto-detect auth when auth_mode is omitted.
    if api_key:
        client_kwargs["api_key"] = api_key
        return Elasticsearch(es_url, **client_kwargs)

    if username and password:
        client_kwargs["basic_auth"] = (username, password)
        return Elasticsearch(es_url, **client_kwargs)

    return Elasticsearch(es_url, **client_kwargs)


def _index_name(text: str) -> str:
    """A valid Elasticsearch index name: lowercase, without the characters ES rejects."""
    return re.sub(r"[^a-z0-9_.-]+", "-", text.lower()).strip("-_.")[:200]


def _default_index(input_file: dict[str, Any], workflow_id: str | None) -> str:
    """<tool>-<input> for a worker's timeline file, such as ileapp-myphone.

    The tool is the first part of the file's data type (ileapp:timeline). The input is
    the file name without its extension, "_partNNN", and what the workers append to
    it: "_<tool>..." (myphone_ileapp_timeline) or "_<artifact>" when the data type ends
    with the artifact (dissect:timeline:browser.history, mypc_browser_history).
    """
    data_type = input_file.get("data_type") or ""
    parts = data_type.split(":")
    tool = _index_name(parts[0]) if len(parts) > 1 else ""
    name = input_file.get("display_name") or os.path.basename(input_file.get("path") or "")
    name = re.sub(r"\.(jsonl|ndjson|json|txt|csv|log)$", "", name, flags=re.IGNORECASE)
    name = re.sub(r"_part\d+$", "", name)
    if tool:
        before_tool = re.split(rf"_{re.escape(tool)}(?:_|$)", name, flags=re.IGNORECASE)[0]
        if before_tool != name:
            name = before_tool
        elif len(parts) > 2:
            artifact = re.sub(r"[^a-z0-9]+", "_", parts[-1].lower()).strip("_")
            if artifact and name.lower().endswith("_" + artifact):
                name = name[: -len(artifact) - 1]
    source = _index_name(name)
    if tool and source:
        return f"{tool}-{source}"
    return f"openrelik-{source or _index_name(workflow_id or '') or 'export'}"


def _is_json_lines(input_file: dict[str, Any]) -> bool:
    name = input_file.get("display_name") or input_file.get("path") or ""
    return name.lower().endswith(JSON_LINES_EXTENSIONS)


def _normalize_document(raw: str, parse_json_lines: bool) -> dict[str, Any]:
    if not parse_json_lines:
        return {"message": raw.rstrip("\n")}

    parsed = json.loads(raw)
    if isinstance(parsed, dict):
        return parsed

    return {"value": parsed}


def _is_bulk_action(document: dict[str, Any]) -> bool:
    """An Elasticsearch bulk action line, such as {"index": {"_index": "x"}}."""
    return (
        len(document) == 1
        and next(iter(document)) in BULK_ACTIONS
        and isinstance(next(iter(document.values())), dict)
    )


@celery.task(bind=True, name=TASK_NAME, metadata=TASK_METADATA)
def export(
    self,
    pipe_result: str = None,
    input_files: list = None,
    output_path: str = None,
    workflow_id: str = None,
    task_config: dict = None,
) -> str:
    """Export upstream worker result files to Elasticsearch with the bulk API."""
    del output_path
    input_files = get_input_files(pipe_result, input_files or [])
    task_config = task_config or {}
    passed_over = [
        f.get("display_name") or os.path.basename(f.get("path") or "")
        for f in input_files
        if not _is_json_lines(f)
    ]
    input_files = [f for f in input_files if _is_json_lines(f)]
    if not input_files:
        raise RuntimeError(
            "No JSON lines files (.jsonl, .ndjson, .json) in the input: "
            + (", ".join(passed_over) or "none")
        )

    index_name = (task_config.get("index_name") or "").strip() or None

    id_field = task_config.get("id_field")
    parse_json_lines = _to_bool(task_config.get("parse_json_lines"), default=True)

    client = _build_es_client(task_config)

    counts = {"skipped_lines": 0, "bulk_action_lines": 0}
    indexes: dict[str, int] = {}

    def actions():
        for input_file in input_files:
            file_path = input_file.get("path")
            display_name = input_file.get("display_name")
            file_index = index_name or _default_index(input_file, workflow_id)

            with open(file_path, encoding="utf-8", errors="replace") as file_handle:
                for line_number, line in enumerate(file_handle, start=1):
                    if not line.strip():
                        continue

                    try:
                        document = _normalize_document(line, parse_json_lines)
                    except json.JSONDecodeError:
                        counts["skipped_lines"] += 1
                        continue

                    # Bulk NDJSON files carry action lines; the index is ours.
                    if parse_json_lines and _is_bulk_action(document):
                        counts["bulk_action_lines"] += 1
                        target = next(iter(document.values())).get("_index")
                        if not index_name and isinstance(target, str) and _index_name(target):
                            file_index = _index_name(target)
                        continue

                    # Kibana data views use @timestamp; Timesketch JSONL has datetime.
                    if "datetime" in document:
                        document.setdefault("@timestamp", document["datetime"])
                    document.setdefault("openrelik_workflow_id", workflow_id)
                    document.setdefault("openrelik_source_file", display_name)
                    document.setdefault("openrelik_source_path", file_path)
                    document.setdefault("openrelik_line_number", line_number)

                    indexes[file_index] = indexes.get(file_index, 0) + 1
                    action = {"_index": file_index, "_source": document}
                    doc_id = document.get(id_field) if id_field else None
                    if doc_id:
                        action["_id"] = str(doc_id)
                    yield action

    indexed_documents = 0
    failed_documents = 0
    first_errors = []
    for ok, item in streaming_bulk(
        client,
        actions(),
        chunk_size=BULK_CHUNK_SIZE,
        max_chunk_bytes=BULK_MAX_CHUNK_BYTES,
        raise_on_error=False,
        raise_on_exception=False,
    ):
        if ok:
            indexed_documents += 1
        else:
            failed_documents += 1
            if len(first_errors) < MAX_ERRORS_KEPT:
                first_errors.append(json.dumps(item, default=str))

        if (indexed_documents + failed_documents) % BULK_CHUNK_SIZE == 0:
            self.send_event(
                "task-progress",
                data={
                    "indexed_documents": indexed_documents,
                    "failed_documents": failed_documents,
                    "index_names": sorted(indexes),
                },
            )

    if failed_documents and not indexed_documents:
        raise RuntimeError(
            f"No documents were indexed; {failed_documents} failed. "
            f"First error: {first_errors[0]}"
        )

    return create_task_result(
        output_files=[],
        workflow_id=workflow_id,
        command="elasticsearch.bulk",
        meta={
            "index_name": ", ".join(sorted(indexes)),
            "indexes": indexes,
            "indexed_documents": indexed_documents,
            "failed_documents": failed_documents,
            "first_errors": first_errors,
            "files_passed_over": passed_over,
            **counts,
        },
    )
