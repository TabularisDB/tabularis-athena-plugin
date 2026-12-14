import json

import boto3
from botocore.stub import Stubber
import pytest

from athena_plugin.rpc import receive


@pytest.fixture
def athena(monkeypatch):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")

    class Session:
        def __init__(self, *, profile_name, region_name):
            assert (profile_name, region_name) == ("discovery-fixture", "eu-west-1")

        def client(self, name, *, config):
            assert name == "athena"
            return client

    monkeypatch.setattr("athena_plugin.connection.boto3.Session", Session)
    with Stubber(client) as stub:
        yield stub
        stub.assert_no_pending_responses()


def rpc(method, **params):
    return receive(json.dumps({
        "jsonrpc": "2.0", "id": 8, "method": method,
        "params": {"params": {"database": "selected", "extra": {
            "profile": "discovery-fixture", "region": "eu-west-1",
            "workgroup": "governed", "catalog": "federated", "database": "saved",
        }}, **params},
    }))[0]


@pytest.mark.parametrize(("method", "operation", "field", "name_key", "scope"), [
    ("get_catalogs", "list_data_catalogs", "DataCatalogsSummary", "CatalogName", {}),
    ("get_databases", "list_databases", "DatabaseList", "Name", {"CatalogName": "federated"}),
])
def test_catalog_and_database_discovery_follows_next_token(athena, method, operation, field, name_key, scope):
    request = {"WorkGroup": "governed", **scope}
    athena.add_response(operation, {field: [{name_key: "z"}], "NextToken": "next"}, request)
    athena.add_response(operation, {field: [{name_key: "a"}]}, {**request, "NextToken": "next"})
    assert rpc(method)["result"] == ["a", "z"]


@pytest.mark.parametrize(("method", "name", "comment"), [
    ("get_tables", "events", "Telemetry"), ("get_views", "daily", None),
])
def test_tables_and_views_use_active_database(athena, method, name, comment):
    scope = {"WorkGroup": "governed", "CatalogName": "federated", "DatabaseName": "selected"}
    athena.add_response("list_table_metadata", {"TableMetadataList": [
        {"Name": "events", "TableType": "EXTERNAL_TABLE", "Parameters": {"comment": "Telemetry"}},
    ], "NextToken": "next"}, scope)
    athena.add_response("list_table_metadata", {"TableMetadataList": [
        {"Name": "daily", "TableType": "VIRTUAL_VIEW"},
    ]}, {**scope, "NextToken": "next"})
    metadata = {"schema": None, "comment": comment} if method == "get_tables" else {"definition": None}
    assert rpc(method, schema=None)["result"] == [{"name": name, **metadata}]


@pytest.mark.parametrize(("method", "argument"), [("get_columns", "table"), ("get_view_columns", "view_name")])
def test_columns_preserve_athena_types_and_partition_keys(athena, method, argument):
    athena.add_response("get_table_metadata", {"TableMetadata": {
        "Name": "events",
        "Columns": [{"Name": "amount", "Type": "decimal(38,9)", "Comment": "Exact"}],
        "PartitionKeys": [{"Name": "day", "Type": "date"}, {"Name": "amount", "Type": "string"}],
    }}, {"WorkGroup": "governed", "CatalogName": "federated", "DatabaseName": "selected",
         "TableName": "events"})
    assert rpc(method, **{argument: "events"})["result"] == [
        {"name": "amount", "data_type": "decimal(38,9)", "comment": "Exact",
         "is_pk": False, "is_nullable": True, "is_auto_increment": False},
        {"name": "day", "data_type": "date", "comment": None,
         "is_pk": False, "is_nullable": True, "is_auto_increment": False},
    ]


def test_explorer_database_in_schema_overrides_saved_database(athena):
    athena.add_response("list_table_metadata", {"TableMetadataList": [{"Name": "events"}]}, {
        "WorkGroup": "governed", "CatalogName": "federated", "DatabaseName": "sidebar",
    })
    assert rpc("get_tables", schema="sidebar")["result"][0]["name"] == "events"


def test_explorer_routines_are_empty_without_creating_an_aws_session(monkeypatch):
    def unexpected_session(**settings):
        pytest.fail("Routine discovery should not create an AWS session")

    monkeypatch.setattr("athena_plugin.connection.boto3.Session", unexpected_session)
    assert rpc("get_routines", schema="sidebar")["result"] == []


def test_denied_metadata_is_reported_as_an_error(athena):
    athena.add_client_error("list_databases", service_error_code="AccessDeniedException",
                            service_message="includes private details", http_status_code=403,
                            expected_params={"WorkGroup": "governed", "CatalogName": "federated"})
    assert rpc("get_databases")["error"] == {
        "code": -32000, "message": "AWS denied the Athena request. Check the AWS identity and Athena permissions.",
    }


def workgroups(scope="account-setup", **args):
    return receive(json.dumps({
        "jsonrpc": "2.0", "id": 9, "method": "extension", "params": {
            "method": "athena_list_workgroups",
            "context": {"plugin_id": "amazon-athena", "scope": scope},
            "args": {"profile": "discovery-fixture", "region": "eu-west-1", **args},
        },
    }))[0]


def test_workgroup_discovery_pages_and_filters_disabled_groups(athena):
    athena.add_response("list_work_groups", {"WorkGroups": [
        {"Name": "reports", "State": "ENABLED"}, {"Name": "retired", "State": "DISABLED"},
    ], "NextToken": "next"}, {})
    athena.add_response("list_work_groups", {
        "WorkGroups": [{"Name": "analytics", "State": "ENABLED"}],
    }, {"NextToken": "next"})
    assert workgroups()["result"] == ["analytics", "reports"]


def test_workgroup_discovery_permission_error_allows_manual_entry(athena):
    athena.add_client_error("list_work_groups", service_error_code="AccessDeniedException",
                            service_message="includes private details", http_status_code=403,
                            expected_params={})
    assert workgroups()["error"]["message"] == "AWS denied ListWorkGroups. Enter the workgroup name manually."


def test_workgroup_discovery_requires_a_named_profile_region_and_setup_scope(monkeypatch):
    def unexpected_session(**settings):
        pytest.fail("Incomplete workgroup discovery should not create an AWS session")

    monkeypatch.setattr("athena_plugin.connection.boto3.Session", unexpected_session)
    assert workgroups(profile="")["error"]["code"] == -32602
    assert workgroups(region="")["error"]["code"] == -32602
    assert workgroups(scope="account")["error"]["code"] == -32602
