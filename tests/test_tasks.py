from unittest import mock

import pytest

from src import tasks


def test_normalize_document_json_dict():
    result = tasks._normalize_document('{"event":"login"}\n', True)
    assert result == {"event": "login"}


def test_normalize_document_json_scalar():
    result = tasks._normalize_document('"hello"\n', True)
    assert result == {"value": "hello"}


def test_normalize_document_raw_text():
    result = tasks._normalize_document("line\n", False)
    assert result == {"message": "line"}


@mock.patch("src.tasks.Elasticsearch")
def test_build_es_client_with_api_key(mock_es):
    with mock.patch.dict(
        "os.environ",
        {
            "ELASTICSEARCH_URL": "http://localhost:9200",
            "ELASTICSEARCH_API_KEY": "token",
        },
        clear=True,
    ):
        tasks._build_es_client({})

    mock_es.assert_called_once_with(
        "http://localhost:9200",
        verify_certs=True,
        api_key="token",
    )


@mock.patch("src.tasks.Elasticsearch")
def test_build_es_client_task_config_overrides_env(mock_es):
    with mock.patch.dict(
        "os.environ",
        {
            "ELASTICSEARCH_URL": "http://env-es:9200",
            "ELASTICSEARCH_API_KEY": "env-token",
        },
        clear=True,
    ):
        tasks._build_es_client(
            {
                "elasticsearch_url": "https://task-es:9200",
                "auth_mode": "basic",
                "username": "elastic",
                "password": "changeme",
                "verify_certs": False,
            }
        )

    mock_es.assert_called_once_with(
        "https://task-es:9200",
        verify_certs=False,
        basic_auth=("elastic", "changeme"),
    )


def test_build_es_client_auth_mode_validation():
    with pytest.raises(RuntimeError, match="auth_mode"):
        tasks._build_es_client({"auth_mode": "unsupported"})


def test_build_es_client_requires_api_key_for_api_key_mode():
    with pytest.raises(RuntimeError, match="api_key"):
        tasks._build_es_client({"auth_mode": "api_key"})


def test_build_es_client_requires_credentials_for_basic_mode():
    with pytest.raises(RuntimeError, match="username"):
        tasks._build_es_client({"auth_mode": "basic"})


def _fake_streaming_bulk(failures=()):
    """A streaming_bulk stand-in that records the actions it was given."""
    sent = []

    def fake(client, actions, **kwargs):
        for number, action in enumerate(actions):
            sent.append(action)
            if number in failures:
                yield False, {"index": {"error": {"type": "mapper_parsing_exception"}}}
            else:
                yield True, {"index": {"result": "created"}}

    return fake, sent


@mock.patch("src.tasks.create_task_result")
@mock.patch("src.tasks.get_input_files")
@mock.patch("src.tasks._build_es_client")
def test_export_success(
    mock_build_client, mock_get_input_files, mock_create_task_result, tmp_path
):
    input_file = tmp_path / "results.jsonl"
    input_file.write_text('{"id":"1","message":"ok"}\n{"id":"2","message":"ok2"}\n')

    mock_get_input_files.return_value = [
        {"path": str(input_file), "display_name": "results.jsonl"}
    ]

    mock_client = mock.Mock()
    mock_build_client.return_value = mock_client
    mock_create_task_result.return_value = "encoded-result"
    fake, sent = _fake_streaming_bulk()

    with mock.patch("src.tasks.streaming_bulk", fake):
        result = tasks.export.run(
            pipe_result="encoded",
            workflow_id="wf-1",
            task_config={
                "index_name": "openrelik-results",
                "id_field": "id",
                "parse_json_lines": "true",
            },
        )

    assert result == "encoded-result"
    mock_client.index.assert_not_called()
    assert len(sent) == 2
    assert sent[0]["_index"] == "openrelik-results"
    assert sent[0]["_id"] == "1"
    assert sent[0]["_source"]["openrelik_workflow_id"] == "wf-1"
    meta = mock_create_task_result.call_args.kwargs["meta"]
    assert meta["indexed_documents"] == 2
    assert meta["failed_documents"] == 0
    mock_build_client.assert_called_once()


@mock.patch("src.tasks.create_task_result")
@mock.patch("src.tasks.get_input_files")
@mock.patch("src.tasks._build_es_client")
def test_export_skips_bulk_action_lines_and_counts_failures(
    mock_build_client, mock_get_input_files, mock_create_task_result, tmp_path
):
    # Elasticsearch bulk NDJSON: action lines are not documents.
    input_file = tmp_path / "results.ndjson"
    input_file.write_text(
        '{"index":{"_index":"other"}}\n{"message":"a"}\n'
        '{"index":{"_index":"other"}}\n{"message":"b"}\n'
        "not json\n"
    )
    mock_get_input_files.return_value = [
        {"path": str(input_file), "display_name": "results.ndjson"}
    ]
    fake, sent = _fake_streaming_bulk(failures={1})

    with mock.patch("src.tasks.streaming_bulk", fake):
        tasks.export.run(workflow_id="wf-1", task_config={"index_name": "idx"})

    assert [a["_source"]["message"] for a in sent] == ["a", "b"]
    assert all(a["_index"] == "idx" for a in sent)
    assert "_id" not in sent[0]
    meta = mock_create_task_result.call_args.kwargs["meta"]
    assert meta["indexed_documents"] == 1
    assert meta["failed_documents"] == 1
    assert meta["skipped_lines"] == 1
    assert meta["bulk_action_lines"] == 2
    assert "mapper_parsing_exception" in meta["first_errors"][0]


@mock.patch("src.tasks.get_input_files")
@mock.patch("src.tasks._build_es_client")
def test_export_fails_when_nothing_indexed(
    mock_build_client, mock_get_input_files, tmp_path
):
    input_file = tmp_path / "results.jsonl"
    input_file.write_text('{"message":"a"}\n')
    mock_get_input_files.return_value = [
        {"path": str(input_file), "display_name": "results.jsonl"}
    ]
    fake, _ = _fake_streaming_bulk(failures={0})

    with mock.patch("src.tasks.streaming_bulk", fake):
        with pytest.raises(RuntimeError, match="No documents were indexed"):
            tasks.export.run(workflow_id="wf-1", task_config={"index_name": "idx"})


@mock.patch("src.tasks.create_task_result")
@mock.patch("src.tasks.get_input_files")
@mock.patch("src.tasks._build_es_client")
def test_export_sets_timestamp_from_datetime(
    mock_build_client, mock_get_input_files, mock_create_task_result, tmp_path
):
    # Timesketch JSONL has datetime but no @timestamp, which Kibana needs.
    input_file = tmp_path / "timeline.jsonl"
    input_file.write_text(
        '{"message":"a","datetime":"2026-11-26T10:31:12+00:00"}\n'
        '{"message":"b","datetime":"2026-11-26T10:31:12+00:00",'
        '"@timestamp":"2020-01-01T00:00:00+00:00"}\n'
        '{"message":"c"}\n'
    )
    mock_get_input_files.return_value = [
        {"path": str(input_file), "display_name": "timeline.jsonl"}
    ]
    fake, sent = _fake_streaming_bulk()

    with mock.patch("src.tasks.streaming_bulk", fake):
        tasks.export.run(workflow_id="wf-1", task_config={"index_name": "idx"})

    sources = [a["_source"] for a in sent]
    assert sources[0]["@timestamp"] == "2026-11-26T10:31:12+00:00"
    assert sources[1]["@timestamp"] == "2020-01-01T00:00:00+00:00"
    assert "@timestamp" not in sources[2]


@mock.patch("src.tasks.create_task_result")
@mock.patch("src.tasks.get_input_files")
@mock.patch("src.tasks._build_es_client")
def test_export_without_index_name_uses_bulk_action_index(
    mock_build_client, mock_get_input_files, mock_create_task_result, tmp_path
):
    input_file = tmp_path / "x.ndjson"
    input_file.write_text('{"index":{"_index":"ileapp-My Phone"}}\n{"message":"a"}\n')
    mock_get_input_files.return_value = [{
        "path": str(input_file),
        "display_name": "myphone_ileapp_timeline_part001.ndjson",
        "data_type": "ileapp:timeline",
    }]
    fake, sent = _fake_streaming_bulk()

    with mock.patch("src.tasks.streaming_bulk", fake):
        tasks.export.run(workflow_id="wf-1", task_config={"index_name": ""})

    assert [a["_index"] for a in sent] == ["ileapp-my-phone"]
    meta = mock_create_task_result.call_args.kwargs["meta"]
    assert meta["index_name"] == "ileapp-my-phone"
    assert meta["indexes"] == {"ileapp-my-phone": 1}


@mock.patch("src.tasks.create_task_result")
@mock.patch("src.tasks.get_input_files")
@mock.patch("src.tasks._build_es_client")
def test_export_without_index_name_uses_tool_and_input(
    mock_build_client, mock_get_input_files, mock_create_task_result, tmp_path
):
    first = tmp_path / "a.jsonl"
    first.write_text('{"message":"a"}\n')
    second = tmp_path / "b.jsonl"
    second.write_text('{"message":"b"}\n')
    mock_get_input_files.return_value = [
        {"path": str(first), "display_name": "Alices Mac_macapt_timeline.jsonl",
         "data_type": "macapt:timeline"},
        {"path": str(second), "display_name": "results.jsonl"},
    ]
    fake, sent = _fake_streaming_bulk()

    with mock.patch("src.tasks.streaming_bulk", fake):
        tasks.export.run(workflow_id="wf-1", task_config={})

    assert [a["_index"] for a in sent] == ["macapt-alices-mac", "openrelik-results"]


def test_default_index():
    assert tasks._default_index(
        {"display_name": "00008030-001259123E50802E_ileapp_timeline_part001.ndjson",
         "data_type": "ileapp:timeline"}, "wf") == "ileapp-00008030-001259123e50802e"
    assert tasks._default_index(
        {"display_name": "host_hayabusa.jsonl", "data_type": "hayabusa:detections"}, "wf"
    ) == "hayabusa-host"
    assert tasks._default_index(
        {"display_name": "MYPC_browser_history.jsonl", "data_type": "dissect:timeline:browser.history"},
        "wf") == "dissect-mypc"
    assert tasks._default_index(
        {"display_name": "web01_shell_history_part002.ndjson", "data_type": "uac:timeline:shell_history"},
        "wf") == "uac-web01"
    assert tasks._default_index({"path": "/x/", "display_name": ""}, "WF 1") == "openrelik-wf-1"


def test_checkbox_defaults_use_value():
    # The OpenRelik UI pre-fills a field from "value"; without it a checkbox saves false.
    fields = {f["name"]: f for f in tasks.TASK_METADATA["task_config"]}
    assert fields["parse_json_lines"]["value"] is True
    assert fields["verify_certs"]["value"] is True
    assert fields["index_name"]["required"] is False


@mock.patch("src.tasks.create_task_result")
@mock.patch("src.tasks.get_input_files")
@mock.patch("src.tasks._build_es_client")
def test_export_reads_only_json_lines_files(
    mock_build_client, mock_get_input_files, mock_create_task_result, tmp_path
):
    # A workflow passes on every file: the report zip and TSVs are not timelines.
    report = tmp_path / "report.zip"
    report.write_bytes(b"PK\x03\x04\x14\x00\xcd]\xfb")
    tsv = tmp_path / "calls.tsv"
    tsv.write_text("a\tb\n")
    timeline = tmp_path / "t.jsonl"
    timeline.write_bytes(b'{"message":"a\xff"}\n')
    mock_get_input_files.return_value = [
        {"path": str(report), "display_name": "x_ileapp_report.zip"},
        {"path": str(tsv), "display_name": "Call History.tsv"},
        {"path": str(timeline), "display_name": "x_ileapp_timeline.jsonl"},
    ]
    fake, sent = _fake_streaming_bulk()

    with mock.patch("src.tasks.streaming_bulk", fake):
        tasks.export.run(workflow_id="wf-1", task_config={"index_name": "idx"})

    assert [a["_source"]["message"] for a in sent] == ["a\ufffd"]
    meta = mock_create_task_result.call_args.kwargs["meta"]
    assert meta["files_passed_over"] == ["x_ileapp_report.zip", "Call History.tsv"]


@mock.patch("src.tasks.get_input_files")
def test_export_fails_without_json_lines_files(mock_get_input_files, tmp_path):
    mock_get_input_files.return_value = [{"path": "/x/r.zip", "display_name": "r.zip"}]
    with pytest.raises(RuntimeError, match="No JSON lines files.*r.zip"):
        tasks.export.run(workflow_id="wf-1", task_config={})
