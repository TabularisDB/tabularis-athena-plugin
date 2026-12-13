from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace

from botocore.credentials import Credentials
from botocore.exceptions import EndpointConnectionError
import pytest

from athena_plugin.catalog_cache import CatalogCache
from athena_plugin.query import Queries
from athena_plugin.rpc import dispatch


@pytest.fixture
def aws(monkeypatch):
    class FixtureSession:
        identity = {"Account": "123456789012", "Arn": "fixture-role", "UserId": "fixture-user"}
        token = "fixture-token"
        name = "first"
        listings = 0
        database_listings = 0
        identities = 0
        unavailable = False

        def get_credentials(self):
            return Credentials("fixture-key", "fixture-secret", self.token)

        def client(self, name, *, config, **signing):
            if signing:
                assert signing == {"aws_access_key_id": "fixture-key", "aws_secret_access_key": "fixture-secret",
                                   "aws_session_token": self.token}
            if name == "athena":
                return SimpleNamespace(meta=SimpleNamespace(endpoint_url="https://athena.example"),
                                       close=lambda: None, get_paginator=self.paginator)
            assert name == "sts"
            return SimpleNamespace(close=lambda: None, get_caller_identity=self.caller)

        def caller(self):
            self.identities += 1
            if self.unavailable:
                raise EndpointConnectionError(endpoint_url="https://sts.example")
            return self.identity

        def paginator(self, operation):
            if operation == "list_databases":
                def databases(**request):
                    assert request == {"CatalogName": "AwsDataCatalog", "WorkGroup": "primary"}
                    self.database_listings += 1
                    yield {"DatabaseList": [{"Name": "default"}, {"Name": "other"}]}

                return SimpleNamespace(paginate=databases)
            assert operation == "list_table_metadata"

            def pages(**request):
                assert request["CatalogName"] == "AwsDataCatalog"
                assert request["WorkGroup"] == "primary"
                assert request["DatabaseName"] in {"default", "other"}
                self.listings += 1
                yield {"TableMetadataList": [{"Name": self.name, "TableType": "EXTERNAL_TABLE"}]}
                yield {"TableMetadataList": [{"Name": "report", "TableType": "VIRTUAL_VIEW"}]}

            return SimpleNamespace(paginate=pages)

    fixture = FixtureSession()
    monkeypatch.setattr("athena_plugin.connection.boto3.Session", lambda **kwargs: fixture)
    return fixture


def send(cache, method="get_tables", owner="saved", *, override="", schema="default", **kwargs):
    if method == "extension":
        params = {"method": "athena_clear_cache", "args": {},
                  "context": {"plugin_id": "amazon-athena", "connection_id": owner}}
    elif method == "initialize":
        params = kwargs
    else:
        params = {"schema": schema, "params": {"connection_id": owner, "extra": {
            "profile": "fixture", "workgroup": "primary", "region": "eu-west-1",
            "schema_cache_minutes": override,
        }}, **kwargs}
    response, stop = dispatch({"id": 1, "method": method, "params": params}, Queries(), Event(), cache)
    assert not stop and "error" not in response, response
    return response["result"]


def test_rediscovers_after_local_clear_and_preserves_other_connections(aws, tmp_path):
    path = tmp_path / "catalog.sqlite3"
    assert send(CatalogCache(path))[0]["name"] == "first"
    cache = CatalogCache(path)
    assert send(cache, "get_views") == [{"name": "report", "definition": None}]
    assert send(cache, owner="other")[0]["name"] == "first"
    assert aws.listings == 2
    aws.name = "updated"
    before_clear = aws.identities
    assert send(cache, "extension") == {"cleared": True}
    assert aws.identities == before_clear
    assert send(cache, owner="other")[0]["name"] == "first"
    assert send(cache)[0]["name"] == "updated"
    assert aws.listings == 3
    assert b"fixture-token" not in path.read_bytes()


def test_cache_partitioned_by_database_caller_and_temporary_session(aws, tmp_path):
    cache = CatalogCache(tmp_path / "catalog.sqlite3")
    assert send(cache)[0]["name"] == "first"
    aws.name = "different-db"
    assert send(cache, schema="other")[0]["name"] == "different-db"
    assert send(cache)[0]["name"] == "first"
    aws.identity = aws.identity | {"UserId": "other-user"}
    aws.name = "different-caller"
    assert send(cache)[0]["name"] == "different-caller"
    aws.token = "new-session"
    aws.name = "different-session"
    assert send(cache)[0]["name"] == "different-session"
    assert aws.listings == 4


def test_refresh_extension_rediscovers_databases_and_active_objects(aws, tmp_path):
    cache = CatalogCache(tmp_path / "catalog.sqlite3")
    assert send(cache, schema="other")[0]["name"] == "first"
    send(cache, "extension")
    aws.name = "updated"
    response, stop = dispatch({"id": 2, "method": "extension", "params": {
        "method": "athena_refresh_catalog",
        "context": {"plugin_id": "amazon-athena", "connection_id": "saved"},
        "args": {"schema": "other"},
        "params": {"connection_id": "different", "database": ["default"], "extra": {
            "profile": "fixture", "workgroup": "primary", "region": "eu-west-1",
        }},
    }}, Queries(), Event(), cache)
    assert not stop and response["result"] == {"refreshed": True}
    assert send(cache, "get_databases") == ["default", "other"]
    assert send(cache, schema="other")[0]["name"] == "updated"
    assert send(cache, "get_views", schema="other") == [{"name": "report", "definition": None}]
    assert (aws.database_listings, aws.listings) == (1, 2)


def test_cache_expires_can_be_disabled_and_fails_open_to_athena(aws, monkeypatch, tmp_path):
    now = 100.0
    monkeypatch.setattr("athena_plugin.catalog_cache.time", lambda: now)
    cache = CatalogCache(tmp_path / "catalog.sqlite3")
    send(cache, "initialize", settings={"schema_cache_minutes": 5})
    assert send(cache)[0]["name"] == "first"
    aws.name = "updated"
    now += 299
    assert send(cache)[0]["name"] == "first"
    now += 1
    assert send(cache)[0]["name"] == "updated"
    aws.name = "direct"
    before = aws.identities
    assert send(cache, override="0")[0]["name"] == "direct"
    assert send(cache, owner=None)[0]["name"] == "direct"
    assert aws.identities == before
    aws.unavailable = True
    assert send(cache)[0]["name"] == "direct"
    aws.unavailable = False
    assert send(cache)[0]["name"] == "updated"


def test_clear_blocks_an_in_flight_response_from_repopulating_disk(aws, monkeypatch, tmp_path):
    path = tmp_path / "catalog.sqlite3"
    entered, finish = Event(), Event()
    original = aws.paginator

    def blocked_paginator(operation):
        paginator = original(operation)

        def pages(**request):
            snapshot = list(paginator.paginate(**request))
            entered.set()
            assert finish.wait(5)
            return snapshot

        return SimpleNamespace(paginate=pages)

    monkeypatch.setattr(aws, "paginator", blocked_paginator)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(send, CatalogCache(path))
        try:
            assert entered.wait(5)
            assert send(CatalogCache(path), "extension") == {"cleared": True}
            aws.name = "after-clear"
        finally:
            finish.set()
        assert pending.result(timeout=5)[0]["name"] == "first"
    assert send(CatalogCache(path))[0]["name"] == "after-clear"


def test_only_new_sql_that_might_change_metadata_clears_the_cache(aws, monkeypatch, tmp_path):
    cache = CatalogCache(tmp_path / "catalog.sqlite3")
    monkeypatch.setattr(Queries, "_run", staticmethod(lambda *_: ("execution", {})))
    monkeypatch.setattr("athena_plugin.query.ResultCursor.read", lambda *_: {"columns": [], "truncated": False})
    assert send(cache)[0]["name"] == "first"
    aws.name = "updated"
    send(cache, "execute_query", query="SELECT 1")
    assert send(cache)[0]["name"] == "first"
    send(cache, "execute_query_batch", queries=["CREATE TABLE sample AS SELECT 1"])
    assert send(cache)[0]["name"] == "updated"
