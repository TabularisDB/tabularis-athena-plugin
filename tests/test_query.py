import json
from queue import Queue
from threading import Event, Thread

import boto3
from botocore.stub import ANY, Stubber
import pytest

from athena_plugin.query import Queries
from athena_plugin.rpc import dispatch, serve


SETTINGS = {"profile": "fixture", "region": "eu-west-1", "workgroup": "test", "database": "sample"}
COLUMNS = [{"Name": "amount", "Type": "decimal"}, {"Name": "note", "Type": "varchar"}]


def request(method="execute_query", **params):
    return {"jsonrpc": "2.0", "id": 9, "method": method,
            "params": {"params": {"extra": SETTINGS}, "session_id": "editor", **params}}


def result_page(*rows, metadata=False, token=None):
    result = {"Rows": [{"Data": [{"VarCharValue": value} if value is not None else {}
                                for value in row]} for row in rows]}
    if metadata:
        result["ResultSetMetadata"] = {"ColumnInfo": COLUMNS}
    return {"ResultSet": result, **({"NextToken": token} if token else {})}


def test_preview_and_cursor_use_one_execution_and_preserve_values(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    queries = Queries()
    tokens = []
    client.meta.events.register(
        "before-parameter-build.athena.StartQueryExecution",
        lambda params, **_: tokens.append(params["ClientRequestToken"]),
    )

    def send(**params):
        return dispatch(request(**params), queries, Event())[0]

    with Stubber(client) as stub:
        stub.add_response("start_query_execution", {"QueryExecutionId": "job-1"}, {
            "QueryString": "SELECT amount, note FROM events", "ClientRequestToken": ANY,
            "WorkGroup": "test", "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "sample"},
        })
        stub.add_response("get_query_execution", {"QueryExecution": {
            "Status": {"State": "SUCCEEDED"}, "Statistics": {"DataScannedInBytes": 524},
        }}, {"QueryExecutionId": "job-1"})
        first = result_page(("amount", "note"), ("12345678901234567890.123", None), metadata=True,
                            token="page2")
        stub.add_response("get_query_results", first, {"QueryExecutionId": "job-1", "MaxResults": 2})
        preview = send(query="SELECT amount, note FROM events", limit=1)["result"]
        assert preview["rows"] == [["12345678901234567890.123", None]]
        assert preview["column_types"] == ["decimal", "varchar"]
        assert preview["pagination"] is None and preview["truncated"]
        assert preview["query_statistics"] == {"DataScannedInBytes": 524}
        assert "error" in send(page=2, limit=1)
        assert "error" in send(page=1, limit=1, execution_id=None)
        assert "error" in send(page=2, limit=1, execution_id="job-1", session_id="other")
        assert "error" in send(page=1, limit=1, execution_id="expired")
        job = preview["execution_id"]
        stub.add_response("get_query_results", result_page(("2", "")), {
            "QueryExecutionId": job, "MaxResults": 1, "NextToken": "page2",
        })
        assert send(page=2, limit=1, execution_id=job)["result"]["rows"] == [["2", ""]]
        stub.add_response("get_query_results", first, {"QueryExecutionId": job, "MaxResults": 2})
        assert send(page=1, limit=1, execution_id=job)["result"]["rows"] == preview["rows"]
        assert len(tokens) == 1
        stub.add_response("start_query_execution", {"QueryExecutionId": "job-2"}, {
            "QueryString": "SELECT amount, note FROM events", "ClientRequestToken": ANY,
            "WorkGroup": "test", "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "sample"},
        })
        stub.add_response("get_query_execution", {
            "QueryExecution": {"Status": {"State": "SUCCEEDED"}},
        }, {"QueryExecutionId": "job-2"})
        stub.add_response("get_query_results", first, {"QueryExecutionId": "job-2", "MaxResults": 2})
        assert send(query="SELECT amount, note FROM events", limit=1)["result"]["execution_id"] == "job-2"
        assert len(set(tokens)) == 2
        stub.assert_no_pending_responses()


def test_full_results_extension_reads_past_preview_without_resubmitting_sql(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    queries = Queries()
    connection = {"connection_id": "saved", "extra": SETTINGS}

    def extension(method, args=None, owner="saved", settings=SETTINGS):
        response, _ = dispatch(request("extension") | {"params": {
            "params": {"connection_id": owner, "extra": settings},
            "context": {"plugin_id": "amazon-athena", "connection_id": owner},
            "method": method, "args": args or {},
        }}, queries, Event())
        return response

    with Stubber(client) as stub:
        stub.add_response("start_query_execution", {"QueryExecutionId": "result-id"}, {
            "QueryString": "SELECT amount, note FROM events", "ClientRequestToken": ANY,
            "WorkGroup": "test", "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "another"},
        })
        stub.add_response("get_query_execution", {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}},
                          {"QueryExecutionId": "result-id"})
        first = result_page(("amount", "note"), ("1", None), metadata=True, token="next")
        stub.add_response("get_query_results", first, {"QueryExecutionId": "result-id", "MaxResults": 2})
        preview, _ = dispatch(request(params=connection, schema="another",
                                      query="SELECT amount, note FROM events", limit=1), queries, Event())
        assert preview["result"]["rows"] == [["1", None]]

        recent = extension("athena_recent_results")["result"]
        assert [{key: value for key, value in item.items() if key != "completed_at_ms"} for item in recent] == [
            {"id": "result-id", "database": "another"},
        ]
        assert extension("athena_recent_results", owner="different")["result"] == []
        args = {"execution_id": "result-id"}
        assert "error" in extension("athena_result_page", args, owner="different")
        assert "error" in extension("athena_result_page", args, settings=SETTINGS | {"workgroup": "other"})
        assert "error" in extension("athena_result_page", {"execution_id": "unknown"})
        stub.add_response("get_query_results", first, {"QueryExecutionId": "result-id", "MaxResults": 200})
        stub.add_response("get_query_results", result_page(("2", "a,b"), ("3", "")), {
            "QueryExecutionId": "result-id", "MaxResults": 200, "NextToken": "next",
        })
        page = extension("athena_result_page", args)["result"]
        assert page == {"columns": ["amount", "note"], "rows": [["1", None]], "next_token": "next"}
        assert extension("athena_result_page", args | {"next_token": "next"})["result"] == {
            "columns": ["amount", "note"], "rows": [["2", "a,b"], ["3", ""]], "next_token": None,
        }
        stub.assert_no_pending_responses()


class DummySession:
    def __init__(self, client):
        self.athena = client

    def client(self, name, *, config):
        assert name == "athena"
        return self.athena


class QueueReader:
    def __init__(self, queue):
        self.queue = queue

    def readline(self, limit):
        return self.queue.get(timeout=5)


class QueueWriter:
    def __init__(self, queue):
        self.queue = queue

    def write(self, text):
        if text.strip():
            self.queue.put(json.loads(text))

    def flush(self):
        pass


def test_run_all_returns_a_snapshot_for_tabularis_to_page_offline(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    statements = ["SELECT amount, note FROM events", "SELECT 1"]
    with Stubber(client) as stub:
        for index, sql in enumerate(statements):
            job = f"job-{index}"
            stub.add_response("start_query_execution", {"QueryExecutionId": job}, {
                "QueryString": sql, "ClientRequestToken": ANY,
                "WorkGroup": "test", "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "sample"},
            })
            stub.add_response("get_query_execution", {
                "QueryExecution": {"Status": {"State": "SUCCEEDED"}},
            }, {"QueryExecutionId": job})
            stub.add_response("get_query_results", result_page(
                ("amount", "note"), ("1", ""), metadata=True, token="continue" if index == 0 else None,
            ), {"QueryExecutionId": job, "MaxResults": 1000})
            if index == 0:
                stub.add_response("get_query_results", result_page(
                    *((str(row), None) for row in range(2, 206)),
                ), {"QueryExecutionId": job, "MaxResults": 999, "NextToken": "continue"})
        response, _ = dispatch(request(
            method="execute_query_batch", queries=statements, limit=1000, page=1,
        ), Queries(), Event())
        first, second = response["result"]
        assert first["error"] is None
        assert [row[0] for row in first["result"]["rows"]] == [str(row) for row in range(1, 206)]
        assert first["result"]["pagination"] == {
            "page": 1, "page_size": 1000, "total_rows": 205, "has_more": False,
        }
        assert second["result"]["rows"] == [["1", ""]]
        stub.assert_no_pending_responses()


def test_stdio_restores_multiple_databases_without_blocking_local_metadata(monkeypatch):
    entered = Event()
    release = Event()
    calls = Queue()

    def discover(connection, method, params, cache=None):
        calls.put((method, connection.database))
        entered.set()
        assert release.wait(5)
        return []

    monkeypatch.setattr("athena_plugin.rpc.discover", discover)
    inputs, outputs = Queue(), Queue()
    thread = Thread(target=serve, args=(QueueReader(inputs), QueueWriter(outputs)), daemon=True)
    thread.start()

    def send(request_id, method, schema):
        payload = request(method=method, schema=schema)
        inputs.put(json.dumps(payload | {"id": request_id}))

    try:
        for index in range(12):
            send(2 * index, "get_tables", f"database_{index}")
            send(2 * index + 1, "get_views", f"database_{index}")
        assert entered.wait(3)

        inputs.put(json.dumps({"jsonrpc": "2.0", "method": "cancel", "params": {"id": 23}}))
        send(100, "get_routines", "database_0")
        send(101, "get_triggers", "database_1")
        for request_id in (100, 101):
            assert outputs.get(timeout=3) == {"jsonrpc": "2.0", "id": request_id, "result": []}

        release.set()
        responses = {}
        for _ in range(24):
            response = outputs.get(timeout=3)
            responses[response["id"]] = response
        assert responses.keys() == set(range(24))
        assert all(responses[index]["result"] == [] for index in range(23))
        assert "cancelled before contacting AWS" in responses[23]["error"]["message"]
        assert calls.qsize() == 23
    finally:
        release.set()
        inputs.put("")
        thread.join(timeout=5)
    assert not thread.is_alive()


@pytest.mark.parametrize(("service_message", "diagnostic"), [
    ("No output location provided.", "workgroup has no query result location"),
    ("Unable to verify/create output bucket private-fixture.", "could not access the workgroup's S3 results bucket"),
    ("Unknown rejection for private-fixture.", "StartQueryExecution failed (InvalidRequestException)"),
])
def test_query_submission_reports_result_configuration_errors(monkeypatch, service_message, diagnostic):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    with Stubber(client) as stub:
        stub.add_client_error("start_query_execution", service_error_code="InvalidRequestException",
                              service_message=service_message, http_status_code=400, expected_params={
                                  "QueryString": "SELECT 1", "ClientRequestToken": ANY,
                                  "WorkGroup": "test",
                                  "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "sample"},
                              })
        response, _ = dispatch(request(query="SELECT 1"), Queries(), Event())
        assert diagnostic in response["error"]["message"]
        assert "private-fixture" not in response["error"]["message"]
        stub.assert_no_pending_responses()


def test_timeout_reports_an_unconfirmed_stop(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    monkeypatch.setattr("athena_plugin.query.QUERY_TIMEOUT", 0)
    with Stubber(client) as stub:
        stub.add_response("start_query_execution", {"QueryExecutionId": "slow-job"}, {
            "QueryString": "SELECT 1", "ClientRequestToken": ANY,
            "WorkGroup": "test", "QueryExecutionContext": {"Catalog": "AwsDataCatalog", "Database": "sample"},
        })
        stub.add_client_error("stop_query_execution", service_error_code="AccessDeniedException",
                              expected_params={"QueryExecutionId": "slow-job"})
        response, _ = dispatch(request(query="SELECT 1"), Queries(), Event())
        assert "Cancellation of slow-job is unconfirmed" in response["error"]["message"]
        stub.assert_no_pending_responses()


@pytest.mark.parametrize("method", ["execute_query", "execute_query_batch"])
def test_stdio_receives_cancel_while_athena_is_running(monkeypatch, method):
    polling = Event()
    stopped = Event()
    submitted = []

    class Client:
        def start_query_execution(self, **params):
            assert len(params["ClientRequestToken"]) == 32
            submitted.append(params["QueryString"])
            return {"QueryExecutionId": "pending-job"}

        def get_query_execution(self, *, QueryExecutionId):
            assert QueryExecutionId == "pending-job"
            polling.set()
            return {"QueryExecution": {"Status": {"State": "RUNNING"}}}

        def stop_query_execution(self, *, QueryExecutionId):
            assert QueryExecutionId == "pending-job"
            stopped.set()

        def close(self):
            pass

    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(Client()))
    inputs, outputs = Queue(), Queue()
    thread = Thread(target=serve, args=(QueueReader(inputs), QueueWriter(outputs)), daemon=True)
    thread.start()
    try:
        params = {"query": "SELECT 1"} if method == "execute_query" else {"queries": ["SELECT 1", "SELECT 2"]}
        inputs.put(json.dumps(request(method=method, **params)))
        assert polling.wait(3)
        inputs.put(json.dumps({"jsonrpc": "2.0", "method": "cancel", "params": {"id": 9}}))
        response = outputs.get(timeout=3)
        assert stopped.is_set()
        assert response["id"] == 9
        if method == "execute_query":
            assert "Stop requested for pending-job" in response["error"]["message"]
        else:
            first, second = response["result"]
            assert "Stop requested for pending-job" in first["error"]
            assert "cancelled before submission" in second["error"]
        assert submitted == ["SELECT 1"]
    finally:
        inputs.put("")
        thread.join(timeout=5)
    assert outputs.empty()
