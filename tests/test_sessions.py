from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from queue import Queue
from threading import Barrier, Event, Lock, Thread

import boto3
from botocore.stub import Stubber
from jsonschema import validate
import pytest

from athena_plugin.connection import Connection
from athena_plugin.query import Queries
from athena_plugin.rpc import AWS_WORKERS, dispatch, serve
from athena_plugin.sessions import BATCH_GET_LIMIT, MAX_LIST_PAGES, _duration_ms, list_sessions


SETTINGS = {"profile": "fixture", "region": "eu-west-1", "workgroup": "analytics", "database": "demo"}
VALID_UUID = "550e8400-e29b-41d4-a716-446655440000"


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


def rpc_request(method, *, extra=None, **params):
    return {
        "jsonrpc": "2.0",
        "id": 11,
        "method": method,
        "params": {"params": {"extra": SETTINGS if extra is None else extra}, **params},
    }


def make_execution(
    execution_id,
    state,
    *,
    query="SELECT 1",
    database="demo",
    workgroup="analytics",
    statement_type="DML",
    submitted=None,
):
    execution = {
        "QueryExecutionId": execution_id,
        "Status": {"State": state},
    }
    if submitted is not None:
        execution["Status"]["SubmissionDateTime"] = submitted
    if query is not None:
        execution["Query"] = query
    if database is not None:
        execution["QueryExecutionContext"] = {"Database": database}
    if workgroup is not None:
        execution["WorkGroup"] = workgroup
    if statement_type is not None:
        execution["StatementType"] = statement_type
    return execution


def test_manifest_declares_server_sessions_capabilities_and_validates():
    root = Path(__file__).resolve().parents[1]
    manifest = json.loads((root / ".tabularium").read_text(encoding="utf-8"))
    schema = json.loads((root / "docs/reference/registry-driver.schema.json").read_text(encoding="utf-8"))
    validate(manifest, schema)
    assert manifest["capabilities"]["server_sessions"] is True
    assert manifest["capabilities"]["server_session_cancel"] is True


def test_list_server_sessions_filters_active_only_and_maps_fields(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    now = datetime(2026, 12, 28, 12, 0, 30, tzinfo=timezone.utc)
    ids = ["exec-running", "exec-queued", "exec-succeeded", "exec-failed", "exec-cancelled"]
    queries = Queries()
    connection = Connection.from_rpc(
        rpc_request("list_server_sessions")["params"],
        require_database=False,
        require_workgroup=False,
    )
    queries.track_execution("exec-running", connection)

    with Stubber(client) as stub:
        stub.add_response("list_query_executions", {"QueryExecutionIds": ids}, {"WorkGroup": "analytics"})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [
                make_execution(
                    "exec-running",
                    "RUNNING",
                    query="SELECT * FROM orders",
                    database="sales",
                    workgroup="analytics",
                    statement_type="DML",
                    submitted=now - timedelta(seconds=12, milliseconds=500),
                ),
                make_execution(
                    "exec-queued",
                    "QUEUED",
                    query="SHOW DATABASES",
                    database=None,
                    workgroup="analytics",
                    statement_type=None,
                    submitted=now - timedelta(seconds=3),
                ),
                make_execution("exec-succeeded", "SUCCEEDED", submitted=now - timedelta(seconds=20)),
                make_execution("exec-failed", "FAILED", submitted=now - timedelta(seconds=25)),
                make_execution("exec-cancelled", "CANCELLED", submitted=now - timedelta(seconds=30)),
            ],
            "UnprocessedQueryExecutionIds": [],
        }, {"QueryExecutionIds": ids})

        sessions = list_sessions(connection, queries, Event(), now=now)
        stub.assert_no_pending_responses()

    assert sessions == [
        {
            "id": "exec-running",
            "user": "",
            "host": None,
            "database": "sales",
            "command": "DML",
            "state": "RUNNING",
            "duration_ms": 12500,
            "query": "SELECT * FROM orders",
            "is_current": True,
        },
        {
            "id": "exec-queued",
            "user": "",
            "host": None,
            "database": None,
            "command": "QUERY",
            "state": "QUEUED",
            "duration_ms": 3000,
            "query": "SHOW DATABASES",
            "is_current": False,
        },
    ]


def test_list_server_sessions_omits_workgroup_when_unconfigured_and_handles_empty(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    extra = {"profile": "fixture", "region": "eu-west-1"}

    with Stubber(client) as stub:
        stub.add_response("list_query_executions", {}, {})
        response, stop = dispatch(rpc_request("list_server_sessions", extra=extra), Queries(), Event())
        stub.assert_no_pending_responses()

    assert stop is False
    assert response == {"jsonrpc": "2.0", "id": 11, "result": []}


def test_list_server_sessions_batches_over_50_ids_across_pages(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    now = datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc)
    page1_ids = [f"exec-{i:03d}" for i in range(50)]
    page2_ids = [f"exec-{i:03d}" for i in range(50, 100)]
    page3_ids = [f"exec-{i:03d}" for i in range(100, 115)]

    with Stubber(client) as stub:
        stub.add_response("list_query_executions", {
            "QueryExecutionIds": page1_ids, "NextToken": "tok-2",
        }, {"WorkGroup": "analytics"})
        stub.add_response("list_query_executions", {
            "QueryExecutionIds": page2_ids, "NextToken": "tok-3",
        }, {"WorkGroup": "analytics", "NextToken": "tok-2"})
        stub.add_response("list_query_executions", {
            "QueryExecutionIds": page3_ids,
        }, {"WorkGroup": "analytics", "NextToken": "tok-3"})

        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [
                make_execution("exec-000", "RUNNING", submitted=now - timedelta(seconds=5)),
                make_execution("exec-001", "SUCCEEDED", submitted=now - timedelta(seconds=4)),
            ],
        }, {"QueryExecutionIds": page1_ids})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [
                make_execution("exec-075", "QUEUED", submitted=now - timedelta(seconds=15)),
            ],
        }, {"QueryExecutionIds": page2_ids})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [
                make_execution("exec-114", "RUNNING", submitted=now - timedelta(seconds=60)),
            ],
        }, {"QueryExecutionIds": page3_ids})

        response, _ = dispatch(rpc_request("list_server_sessions"), Queries(), Event())
        stub.assert_no_pending_responses()

    ids = [item["id"] for item in response["result"]]
    assert ids == ["exec-000", "exec-075", "exec-114"]


def test_list_server_sessions_chunks_single_response_exceeding_50_ids(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    all_ids = [f"exec-{i:03d}" for i in range(65)]
    with Stubber(client) as stub:
        stub.add_response("list_query_executions", {"QueryExecutionIds": all_ids}, {"WorkGroup": "analytics"})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [make_execution("exec-010", "RUNNING")],
        }, {"QueryExecutionIds": all_ids[:BATCH_GET_LIMIT]})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [make_execution("exec-064", "QUEUED")],
        }, {"QueryExecutionIds": all_ids[BATCH_GET_LIMIT:]})

        response, _ = dispatch(rpc_request("list_server_sessions"), Queries(), Event())
        stub.assert_no_pending_responses()

    assert [item["id"] for item in response["result"]] == ["exec-010", "exec-064"]


def test_duration_ms_handles_timezones_naive_missing_and_clock_skew():
    now = datetime(2026, 12, 28, 12, 0, 10, tzinfo=timezone.utc)
    assert _duration_ms(datetime(2026, 12, 28, 12, 0, 0, tzinfo=timezone.utc), now) == 10000
    plus_two = timezone(timedelta(hours=2))
    assert _duration_ms(datetime(2026, 12, 28, 14, 0, 5, 250000, tzinfo=plus_two), now) == 4750
    assert _duration_ms(datetime(2026, 12, 28, 12, 0, 7), now) == 3000
    assert _duration_ms(now + timedelta(seconds=5), now) == 0
    assert _duration_ms(None, now) is None


def test_is_current_scopes_to_connection_identity_region_and_workgroup():
    queries = Queries()
    primary = Connection("profile-a", "eu-west-1", "analytics", "AwsDataCatalog", "demo")
    same_other_db = Connection("profile-a", "eu-west-1", "analytics", "AwsDataCatalog", "other_db")
    no_workgroup = Connection("profile-a", "eu-west-1", "", "AwsDataCatalog", "")
    other_workgroup = Connection("profile-a", "eu-west-1", "reporting", "AwsDataCatalog", "demo")
    other_region = Connection("profile-a", "us-east-1", "analytics", "AwsDataCatalog", "demo")
    other_profile = Connection("profile-b", "eu-west-1", "analytics", "AwsDataCatalog", "demo")

    queries.track_execution("exec-1", primary)
    assert "exec-1" in queries.active_execution_ids(primary)
    assert "exec-1" in queries.active_execution_ids(same_other_db)
    assert "exec-1" in queries.active_execution_ids(no_workgroup)
    assert "exec-1" not in queries.active_execution_ids(other_workgroup)
    assert "exec-1" not in queries.active_execution_ids(other_region)
    assert "exec-1" not in queries.active_execution_ids(other_profile)

    queries.untrack_execution("exec-1")
    assert queries.active_execution_ids(primary) == frozenset()


def test_concurrent_sessions_and_cancel_do_not_block_behind_running_queries(monkeypatch):
    all_queries_running = Barrier(AWS_WORKERS + 1, timeout=5)
    release_queries = Event()
    lock = Lock()
    started_ids = []
    stopped_ids = []

    class ConcurrentClient:
        def start_query_execution(self, **params):
            with lock:
                execution_id = f"live-exec-{len(started_ids) + 1}"
                started_ids.append(execution_id)
            return {"QueryExecutionId": execution_id}

        def get_query_execution(self, *, QueryExecutionId):
            if not release_queries.is_set():
                try:
                    all_queries_running.wait()
                except Exception:
                    pass
                release_queries.wait(timeout=5)
            return {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}}

        def get_query_results(self, **params):
            return {"ResultSet": {
                "ResultSetMetadata": {"ColumnInfo": [{"Name": "x", "Type": "integer"}]},
                "Rows": [{"Data": [{"VarCharValue": "x"}]}, {"Data": [{"VarCharValue": "1"}]}],
            }}

        def list_query_executions(self, **params):
            assert params == {"WorkGroup": "analytics"}
            with lock:
                ids = list(started_ids) + ["external-exec"]
            return {"QueryExecutionIds": ids}

        def batch_get_query_execution(self, *, QueryExecutionIds):
            now = datetime.now(timezone.utc)
            return {"QueryExecutions": [
                make_execution(qid, "RUNNING", query="SELECT 1", submitted=now - timedelta(seconds=2))
                for qid in QueryExecutionIds
            ]}

        def stop_query_execution(self, *, QueryExecutionId):
            with lock:
                stopped_ids.append(QueryExecutionId)
            return {}

        def close(self):
            pass

    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(ConcurrentClient()))
    inputs, outputs = Queue(), Queue()
    thread = Thread(target=serve, args=(QueueReader(inputs), QueueWriter(outputs)), daemon=True)
    thread.start()

    try:
        # Saturate all general AWS workers with running queries.
        for index in range(AWS_WORKERS):
            inputs.put(json.dumps(rpc_request("execute_query", query="SELECT 1", limit=1) | {"id": index + 1}))

        all_queries_running.wait()

        # list_server_sessions must run immediately even though all AWS_WORKERS are busy.
        inputs.put(json.dumps(rpc_request("list_server_sessions") | {"id": 100}))
        list_resp = outputs.get(timeout=3)
        assert list_resp["id"] == 100
        by_id = {item["id"]: item for item in list_resp["result"]}
        assert len(by_id) == AWS_WORKERS + 1
        assert by_id["external-exec"]["is_current"] is False
        for qid in started_ids:
            assert by_id[qid]["is_current"] is True

        # cancel_server_session must also run immediately without blocking behind queries.
        target_id = started_ids[0]
        inputs.put(json.dumps(rpc_request("cancel_server_session", session_id=target_id) | {"id": 101}))
        cancel_resp = outputs.get(timeout=3)
        assert cancel_resp == {"jsonrpc": "2.0", "id": 101, "result": None}
        assert stopped_ids == [target_id]

        # Release running queries and confirm active execution tracking clears afterwards.
        release_queries.set()
        finished = {}
        for _ in range(AWS_WORKERS):
            resp = outputs.get(timeout=5)
            finished[resp["id"]] = resp
        assert set(finished.keys()) == set(range(1, AWS_WORKERS + 1))
        assert all("result" in resp for resp in finished.values())

        inputs.put(json.dumps(rpc_request("list_server_sessions") | {"id": 102}))
        after_resp = outputs.get(timeout=3)
        assert after_resp["id"] == 102
        assert all(item["is_current"] is False for item in after_resp["result"])
    finally:
        release_queries.set()
        inputs.put("")
        thread.join(timeout=5)
    assert not thread.is_alive()


@pytest.mark.parametrize("bad_id", [
    None,
    "",
    "   ",
    f" {VALID_UUID}",
    f"{VALID_UUID} ",
    f" {VALID_UUID} ",
    f"{VALID_UUID}\n",
    "exec with spaces",
    "exec\tid",
    12345,
    True,
    [],
    {},
    "../secret",
    "exec;DROP",
    "exec/123",
    "-leading-dash",
    "a" * 129,
])
def test_cancel_server_session_rejects_invalid_session_id_before_calling_aws(monkeypatch, bad_id):
    def fail_if_called(**kwargs):
        raise AssertionError("AWS SDK must not be called for invalid session_id")

    monkeypatch.setattr("athena_plugin.connection.boto3.Session", fail_if_called)
    response, stop = dispatch(rpc_request("cancel_server_session", session_id=bad_id), Queries(), Event())
    assert stop is False
    assert response["error"]["code"] == -32602
    assert "Invalid Athena query execution ID" in response["error"]["message"]


def test_cancel_server_session_stops_valid_execution(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    with Stubber(client) as stub:
        stub.add_response("stop_query_execution", {}, {"QueryExecutionId": VALID_UUID})
        response, stop = dispatch(rpc_request("cancel_server_session", session_id=VALID_UUID), Queries(), Event())
        stub.assert_no_pending_responses()

    assert stop is False
    assert response == {"jsonrpc": "2.0", "id": 11, "result": None}


@pytest.mark.parametrize(("error_code", "service_message", "expected"), [
    (
        "AccessDeniedException",
        "User arn:aws:iam::123456789012:user/private-fixture is not authorized",
        "athena:StopQueryExecution",
    ),
    (
        "InvalidRequestException",
        f"QueryExecution {VALID_UUID} was not found in private-fixture",
        "was not found",
    ),
    (
        "InvalidRequestException",
        "Query has already finished in private-fixture",
        "no longer running",
    ),
    (
        "InvalidRequestException",
        "Unexpected rejection in private-fixture",
        "StopQueryExecution (InvalidRequestException)",
    ),
])
def test_cancel_server_session_maps_aws_errors_safely(monkeypatch, error_code, service_message, expected):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    with Stubber(client) as stub:
        stub.add_client_error(
            "stop_query_execution",
            service_error_code=error_code,
            service_message=service_message,
            http_status_code=400,
            expected_params={"QueryExecutionId": VALID_UUID},
        )
        response, stop = dispatch(rpc_request("cancel_server_session", session_id=VALID_UUID), Queries(), Event())
        stub.assert_no_pending_responses()

    assert stop is False
    assert response["error"]["code"] == -32000
    assert expected in response["error"]["message"]
    assert "private-fixture" not in response["error"]["message"]


@pytest.mark.parametrize(("operation", "expected"), [
    ("list_query_executions", "athena:ListQueryExecutions"),
    ("batch_get_query_execution", "athena:BatchGetQueryExecution"),
])
def test_list_server_sessions_maps_access_denied_errors(monkeypatch, operation, expected):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    with Stubber(client) as stub:
        if operation == "list_query_executions":
            stub.add_client_error(
                "list_query_executions",
                service_error_code="AccessDeniedException",
                service_message="Denied for private-fixture",
                http_status_code=400,
                expected_params={"WorkGroup": "analytics"},
            )
        else:
            stub.add_response("list_query_executions", {"QueryExecutionIds": [VALID_UUID]}, {"WorkGroup": "analytics"})
            stub.add_client_error(
                "batch_get_query_execution",
                service_error_code="AccessDeniedException",
                service_message="Denied for private-fixture",
                http_status_code=400,
                expected_params={"QueryExecutionIds": [VALID_UUID]},
            )
        response, stop = dispatch(rpc_request("list_server_sessions"), Queries(), Event())
        stub.assert_no_pending_responses()

    assert stop is False
    assert response["error"]["code"] == -32000
    assert expected in response["error"]["message"]
    assert "private-fixture" not in response["error"]["message"]


def test_terminate_server_session_returns_method_not_found_without_calling_aws(monkeypatch):
    def fail_if_called(**kwargs):
        raise AssertionError("AWS SDK must not be called for terminate_server_session")

    monkeypatch.setattr("athena_plugin.connection.boto3.Session", fail_if_called)
    response, stop = dispatch(rpc_request("terminate_server_session", session_id=VALID_UUID), Queries(), Event())
    assert stop is False
    assert response["error"]["code"] == -32601
    assert "does not support terminating server sessions" in response["error"]["message"]
    assert "cancel_server_session" in response["error"]["message"]


def test_list_server_sessions_retries_unprocessed_ids_and_succeeds(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    now = datetime(2026, 12, 28, 12, 0, 30, tzinfo=timezone.utc)
    connection = Connection.from_rpc(
        rpc_request("list_server_sessions")["params"],
        require_database=False,
        require_workgroup=False,
    )

    with Stubber(client) as stub:
        stub.add_response("list_query_executions", {"QueryExecutionIds": ["q-1", "q-2"]}, {"WorkGroup": "analytics"})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [make_execution("q-1", "RUNNING", submitted=now - timedelta(seconds=5))],
            "UnprocessedQueryExecutionIds": [
                {"QueryExecutionId": "q-2", "ErrorCode": "ThrottlingException", "ErrorMessage": "arn:aws:secret"},
            ],
        }, {"QueryExecutionIds": ["q-1", "q-2"]})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [make_execution("q-2", "QUEUED", submitted=now - timedelta(seconds=2))],
            "UnprocessedQueryExecutionIds": [],
        }, {"QueryExecutionIds": ["q-2"]})

        sessions = list_sessions(connection, Queries(), Event(), now=now)
        stub.assert_no_pending_responses()

    assert [s["id"] for s in sessions] == ["q-1", "q-2"]


def test_list_server_sessions_raises_on_persistent_unprocessed_ids_without_leaking_message(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    with Stubber(client) as stub:
        stub.add_response("list_query_executions", {"QueryExecutionIds": ["q-1"]}, {"WorkGroup": "analytics"})
        unprocessed = [{
            "QueryExecutionId": "q-1",
            "ErrorCode": "AccessDeniedException",
            "ErrorMessage": "User arn:aws:iam::123456789012:role/private is not authorized",
        }]
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [],
            "UnprocessedQueryExecutionIds": unprocessed,
        }, {"QueryExecutionIds": ["q-1"]})
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [],
            "UnprocessedQueryExecutionIds": unprocessed,
        }, {"QueryExecutionIds": ["q-1"]})

        response, stop = dispatch(rpc_request("list_server_sessions"), Queries(), Event())
        stub.assert_no_pending_responses()

    assert stop is False
    assert response["error"]["code"] == -32000
    assert "AccessDeniedException" in response["error"]["message"]
    assert "123456789012" not in response["error"]["message"]


def test_list_server_sessions_maps_throttling_error(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    with Stubber(client) as stub:
        stub.add_client_error(
            "list_query_executions",
            service_error_code="ThrottlingException",
            service_message="Rate exceeded for account 123456789012",
            http_status_code=400,
            expected_params={"WorkGroup": "analytics"},
        )
        response, stop = dispatch(rpc_request("list_server_sessions"), Queries(), Event())
        stub.assert_no_pending_responses()

    assert stop is False
    assert response["error"]["code"] == -32000
    assert "throttled" in response["error"]["message"].lower()
    assert "123456789012" not in response["error"]["message"]


def test_list_server_sessions_rejects_repeated_next_token(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))

    with Stubber(client) as stub:
        stub.add_response("list_query_executions", {"QueryExecutionIds": ["q-1"], "NextToken": "tok-1"}, {"WorkGroup": "analytics"})
        stub.add_response("list_query_executions", {"QueryExecutionIds": ["q-2"], "NextToken": "tok-1"}, {"WorkGroup": "analytics", "NextToken": "tok-1"})
        response, stop = dispatch(rpc_request("list_server_sessions"), Queries(), Event())
        stub.assert_no_pending_responses()

    assert stop is False
    assert response["error"]["code"] == -32000
    assert "token" in response["error"]["message"].lower()


def test_list_server_sessions_caps_at_max_list_pages(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kw: DummySession(client))
    now = datetime(2026, 12, 28, 12, 0, 30, tzinfo=timezone.utc)
    connection = Connection.from_rpc(
        rpc_request("list_server_sessions")["params"],
        require_database=False,
        require_workgroup=False,
    )

    with Stubber(client) as stub:
        expected_ids = []
        for idx in range(MAX_LIST_PAGES):
            expected_req = {"WorkGroup": "analytics"}
            if idx > 0:
                expected_req["NextToken"] = f"tok-{idx}"
            qid = f"q-{idx}"
            expected_ids.append(qid)
            stub.add_response(
                "list_query_executions",
                {"QueryExecutionIds": [qid], "NextToken": f"tok-{idx + 1}"},
                expected_req,
            )
        stub.add_response("batch_get_query_execution", {
            "QueryExecutions": [make_execution(qid, "RUNNING", submitted=now) for qid in expected_ids],
            "UnprocessedQueryExecutionIds": [],
        }, {"QueryExecutionIds": expected_ids})

        sessions = list_sessions(connection, Queries(), Event(), now=now)
        stub.assert_no_pending_responses()

    assert len(sessions) == MAX_LIST_PAGES


def test_cancel_server_session_not_blocked_by_in_flight_list(monkeypatch):
    list_started = Event()
    release_list = Event()
    cancel_called = Event()

    def slow_list(connection, queries, cancelled):
        list_started.set()
        release_list.wait(timeout=5)
        return []

    def fast_cancel(connection, session_id, cancelled):
        cancel_called.set()
        return None

    monkeypatch.setattr("athena_plugin.rpc.list_sessions", slow_list)
    monkeypatch.setattr("athena_plugin.rpc.cancel_session", fast_cancel)

    incoming = Queue()
    outgoing = Queue()
    server_thread = Thread(target=serve, args=(QueueReader(incoming), QueueWriter(outgoing)))
    server_thread.start()
    try:
        list_req = rpc_request("list_server_sessions")
        list_req["id"] = 1
        incoming.put(json.dumps(list_req) + "\n")
        assert list_started.wait(timeout=5)

        cancel_req = rpc_request("cancel_server_session", session_id=VALID_UUID)
        cancel_req["id"] = 2
        incoming.put(json.dumps(cancel_req) + "\n")
        assert cancel_called.wait(timeout=5)
        cancel_resp = outgoing.get(timeout=5)
        assert cancel_resp == {"jsonrpc": "2.0", "id": 2, "result": None}

        release_list.set()
        list_resp = outgoing.get(timeout=5)
        assert list_resp == {"jsonrpc": "2.0", "id": 1, "result": []}

        incoming.put(json.dumps({"jsonrpc": "2.0", "id": 3, "method": "shutdown"}) + "\n")
        assert outgoing.get(timeout=5) == {"jsonrpc": "2.0", "id": 3, "result": None}
    finally:
        release_list.set()
        server_thread.join(timeout=5)

