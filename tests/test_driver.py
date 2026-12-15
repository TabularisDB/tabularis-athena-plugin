import json
from pathlib import Path
import shutil
import subprocess
import sys

import boto3
from botocore.stub import Stubber
import pytest

from athena_plugin.connection import Connection, ConnectionSettingsError
from athena_plugin.rpc import receive


def test_workgroup_and_database_use_the_selected_profile():
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    connection = Connection("test-profile", "eu-west-1", "analytics", "AwsDataCatalog", "demo")

    class Session:
        def client(self, name, *, config):
            assert name == "athena"
            assert config.connect_timeout == 3
            return client

    def session_factory(*, profile_name, region_name):
        assert (profile_name, region_name) == ("test-profile", "eu-west-1")
        return Session()

    with Stubber(client) as stub:
        stub.add_response("get_work_group", {"WorkGroup": {"Name": "analytics", "State": "ENABLED"}},
                          {"WorkGroup": "analytics"})
        stub.add_response("get_database", {"Database": {"Name": "demo"}},
                          {"CatalogName": "AwsDataCatalog", "DatabaseName": "demo", "WorkGroup": "analytics"})
        connection.verify(session_factory)
        stub.assert_no_pending_responses()


def credential_params(**extra):
    return {"params": {"extra": {
        "aws_identity": "access_keys", "region": "eu-west-1", "workgroup": "analytics",
        "database": "demo", **extra,
    }}}


@pytest.mark.parametrize(("key_id", "token"), [("AKIAFIXTURE", None), ("ASIAFIXTURE", "fixture-token")])
def test_access_keys_are_passed_to_boto_without_using_a_saved_profile(key_id, token):
    client = boto3.client("athena", region_name="eu-west-1",
                          aws_access_key_id="fixture", aws_secret_access_key="fixture")
    connection = Connection.from_rpc(credential_params(
        profile="saved-profile", access_key_id=key_id, secret_access_key="fixture-secret", session_token=token,
    ))

    class Session:
        def client(self, name, *, config):
            assert name == "athena"
            return client

    def session_factory(**settings):
        assert settings == {
            "region_name": "eu-west-1", "aws_access_key_id": key_id,
            "aws_secret_access_key": "fixture-secret", "aws_session_token": token,
        }
        return Session()

    with Stubber(client) as stub:
        stub.add_response("get_work_group", {"WorkGroup": {"Name": "analytics", "State": "ENABLED"}},
                          {"WorkGroup": "analytics"})
        stub.add_response("get_database", {"Database": {"Name": "demo"}}, {
            "CatalogName": "AwsDataCatalog", "DatabaseName": "demo", "WorkGroup": "analytics",
        })
        connection.verify(session_factory)
        stub.assert_no_pending_responses()

    assert key_id not in repr(connection)
    assert "fixture-secret" not in repr(connection.result_scope())


def test_temporary_access_key_requires_token():
    params = credential_params(access_key_id="ASIAFIXTURE", secret_access_key="fixture-secret")
    with pytest.raises(ConnectionSettingsError, match="require an AWS session token"):
        Connection.from_rpc(params)


def test_incomplete_access_keys_do_not_fall_back_to_saved_profile():
    params = credential_params(access_key_id="AKIAFIXTURE", profile="saved-profile")
    with pytest.raises(ConnectionSettingsError, match="secret access key"):
        Connection.from_rpc(params)


def test_profile_ignores_saved_access_keys():
    params = credential_params(aws_identity="profile", profile="sso-fixture",
                               access_key_id="ASIAFIXTURE", secret_access_key="fixture-secret")
    connection = Connection.from_rpc(params)
    assert connection == Connection("sso-fixture", "eu-west-1", "analytics", "AwsDataCatalog", "demo")


def test_rotated_credentials_have_different_result_scopes():
    config = {"access_key_id": "ASIAFIXTURE", "secret_access_key": "fixture-secret"}
    first = Connection.from_rpc(credential_params(**config, session_token="first-token"))
    second = Connection.from_rpc(credential_params(**config, session_token="second-token"))
    assert first.result_scope() != second.result_scope()


@pytest.mark.parametrize(("line", "code"), [
    ("{", -32700),
    ('{"jsonrpc":"1.0","id":3,"method":"initialize"}', -32600),
    ('{"jsonrpc":"2.0","id":4,"method":"execute_query"}', -32602),
    ('{"jsonrpc":"2.0","id":5,"method":"test_connection","params":{"params":{"extra":{}}}}', -32602),
])
def test_protocol_errors_fail_closed(line, code):
    response, stop = receive(line)
    assert response["error"]["code"] == code
    assert stop is False


def test_stdio_preserves_request_id_and_ignores_notifications():
    root = Path(__file__).resolve().parents[1]
    result = subprocess.run(
        [sys.executable, str(root / "plugin.py")], capture_output=True, encoding="utf-8", check=True,
        input='{"jsonrpc":"2.0","method":"initialize","id":"été"}\n'
              '{"jsonrpc":"2.0","method":"cancel","params":{"id":"unknown"}}\n'
              '{"jsonrpc":"2.0","method":"shutdown","id":2}\n',
    )
    init, shutdown = map(json.loads, result.stdout.splitlines())
    assert (init["id"], init["result"], shutdown["id"], shutdown["result"]) == ("été", None, 2, None)
    assert not result.stderr


@pytest.mark.parametrize("minor", [10, 16])
def test_packaged_launcher_reports_unsupported_interpreter(tmp_path, minor):
    root = Path(__file__).resolve().parents[1]
    entry = shutil.copyfile(root / "plugin.py", tmp_path / "plugin.py")
    (tmp_path / "_vendor").mkdir()
    result = subprocess.run(
        [sys.executable, "-c",
         f"import runpy, sys; sys.version_info = (3, {minor}); runpy.run_path(sys.argv[1], run_name='__main__')",
         str(entry)],
        input='{"jsonrpc":"2.0","method":"initialize","id":1}\n'
              '{"jsonrpc":"2.0","method":"shutdown","id":2}\n',
        capture_output=True, encoding="utf-8", check=True, timeout=5,
    )
    initialize, shutdown = map(json.loads, result.stdout.splitlines())
    assert initialize["id"] == 1
    assert initialize["error"]["code"] == -32000
    assert "supports standard CPython 3.11 through 3.15" in initialize["error"]["message"]
    assert f"launched cpython 3.{minor}" in initialize["error"]["message"]
    assert shutdown == {"jsonrpc": "2.0", "id": 2, "result": None}
    assert not result.stderr
