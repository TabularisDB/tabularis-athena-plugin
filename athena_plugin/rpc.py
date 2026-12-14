"""Serve Athena methods over newline-delimited JSON-RPC."""
import json
import logging
import re
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from time import monotonic

from botocore.exceptions import BotoCoreError, ClientError, ProfileNotFound

from .catalog import discover, list_workgroups
from .catalog_cache import CatalogCache, DEFAULT_CACHE_MINUTES, retention_minutes, saved_connection_id
from .connection import Connection, ConnectionSettingsError
from .query import Queries, QueryError


DISCOVERY = {"get_catalogs", "get_databases", "get_tables", "get_views", "get_columns", "get_view_columns"}
EMPTY_METADATA = {"get_schemas", "get_indexes", "get_foreign_keys", "get_routines", "get_triggers"}
AWS_METHODS = DISCOVERY | {"test_connection", "ping", "execute_query", "execute_query_batch"}
AWS_WORKERS = 4
MAX_PENDING_AWS_REQUESTS = 64
READ_ONLY_SQL = re.compile(r"\s*(?:SELECT|SHOW|DESCRIBE|DESC|WITH|VALUES)\b", re.IGNORECASE)
REFRESH_EXTENSION = "athena_refresh_catalog"
WORKGROUPS_EXTENSION = "athena_list_workgroups"
RESULTS_EXTENSION = "athena_recent_results"
RESULT_PAGE_EXTENSION = "athena_result_page"
AWS_EXTENSIONS = {REFRESH_EXTENSION, WORKGROUPS_EXTENSION, RESULT_PAGE_EXTENSION}
EXTENSIONS = AWS_EXTENSIONS | {RESULTS_EXTENSION, "athena_clear_cache"}


def aws_message(error):
    details = error.response.get("Error", {}) if isinstance(error, ClientError) else {}
    code = details.get("Code")
    operation = error.operation_name if isinstance(error, ClientError) else None
    message = str(details.get("Message", "")).lower()
    if operation == "StartQueryExecution":
        if "no output location provided" in message:
            return ("Athena could not start the query because the workgroup has no query result location. "
                    "Configure managed query results or an S3 result location in the Athena workgroup.")
        if "verify/create output bucket" in message:
            return ("Athena could not access the workgroup's S3 results bucket. "
                    "Check that the bucket exists in the Athena region and that the AWS identity can use it.")
    if code in ("AccessDenied", "AccessDeniedException"):
        if operation == "ListWorkGroups":
            return "AWS denied ListWorkGroups. Enter the workgroup name manually."
        if operation == "StartQueryExecution":
            return "AWS denied StartQueryExecution. Check query permissions for the selected Athena workgroup."
        if operation == "GetQueryResults":
            return "AWS denied GetQueryResults. Check permissions for the workgroup and its query result storage."
        return "AWS denied the Athena request. Check the AWS identity and Athena permissions."
    if code in ("ExpiredToken", "ExpiredTokenException"):
        return "AWS credentials expired. Refresh the profile or replace the temporary credentials."
    if type(error).__name__ in (
        "SSOTokenLoadError", "UnauthorizedSSOTokenError", "TokenRetrievalError",
    ):
        return "AWS SSO login is required. Refresh the selected AWS profile."
    if isinstance(error, ProfileNotFound):
        return "The selected AWS profile was not found in your local AWS configuration."
    if code in ("UnrecognizedClientException", "InvalidClientTokenId", "InvalidSignatureException", "SignatureDoesNotMatch"):
        return "AWS rejected the configured credentials. Check the key ID, secret and session token."
    if operation is not None and isinstance(code, str) and code.isalnum():
        return f"Athena {operation} failed ({code}). Check the workgroup settings and AWS permissions."
    return "Athena API request failed. Verify the AWS credentials, region, workgroup, catalog and database."


def error_response(request_id, code, message):
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}


def decode(line):
    try:
        request = json.loads(line)
    except ValueError:
        return None, error_response(None, -32700, "Parse error")
    if (not isinstance(request, dict) or request.get("jsonrpc") != "2.0"
            or not isinstance(request.get("method"), str)
            or isinstance(request.get("id"), bool)
            or not isinstance(request.get("id"), (str, int, type(None)))):
        return None, error_response(None, -32600, "Invalid request")
    return request, None


def receive(line):
    request, error = decode(line)
    if error is not None:
        return error, False
    return dispatch(request, Queries(), Event())


def execute_batch(queries, connection, params, cancelled, invalidate_catalog=None):
    statements = params.get("queries")
    if not isinstance(statements, list) or not all(isinstance(sql, str) and sql.strip() for sql in statements):
        raise ConnectionSettingsError("Expected a list of SQL statements.")
    if type(params.get("page", 1)) is not int or params.get("page", 1) != 1 or "execution_id" in params:
        raise ConnectionSettingsError("Run All results are paged by Tabularis from the original batch.")

    results = []
    for sql in statements:
        started = monotonic()
        result = error = None
        try:
            result = queries.execute(connection, params | {"query": sql}, cancelled, snapshot=True,
                                     invalidate_catalog=invalidate_catalog)
        except (ConnectionSettingsError, QueryError) as failure:
            error = str(failure)
        except (BotoCoreError, ClientError) as failure:
            error = aws_message(failure)
        results.append({"result": result, "error": error, "execution_time_ms": (monotonic() - started) * 1000})
    return results


def _refresh_catalog(params, owner, cancelled, cache):
    settings = params.get("params")
    args = params.get("args")
    if not isinstance(settings, dict) or not isinstance(args, dict):
        raise ConnectionSettingsError("Expected a saved Athena connection for discovery.")
    metadata = {"params": settings | {"connection_id": owner}, "schema": args.get("schema")}
    connection = Connection.from_rpc(metadata, require_database=False)
    if cancelled.is_set():
        raise QueryError("Athena discovery was cancelled.")
    databases = discover(connection, "get_databases", metadata, cache)
    if cancelled.is_set():
        raise QueryError("Athena discovery was cancelled.")
    if connection.database in databases:
        # Tables and views share a single catalog listing.
        discover(connection, "get_tables", metadata, cache)
    return {"refreshed": True}


def _list_workgroups(params, context, cancelled):
    args = params.get("args")
    if context.get("scope") != "account-setup" or not isinstance(args, dict):
        raise ConnectionSettingsError("Use the Athena connection form to list workgroups.")
    if cancelled.is_set():
        raise QueryError("Athena workgroup discovery was cancelled.")
    connection = Connection.from_rpc({"params": {"extra": {
        "profile": args.get("profile"), "region": args.get("region"),
    }}}, require_database=False, require_workgroup=False)
    workgroups = list_workgroups(connection, cancelled)
    if workgroups is None:
        raise QueryError("Athena workgroup discovery was cancelled.")
    return workgroups


def _extension(params, queries, cancelled, cache):
    context = params.get("context")
    if not isinstance(context, dict) or context.get("plugin_id") != "amazon-athena":
        raise ConnectionSettingsError("Expected an Athena plugin context.")
    action = params["method"]
    if action == WORKGROUPS_EXTENSION:
        return _list_workgroups(params, context, cancelled)
    owner = context.get("connection_id")
    if not isinstance(owner, str) or not owner.strip():
        raise ConnectionSettingsError("Select a saved Athena connection.")
    if action in {RESULTS_EXTENSION, RESULT_PAGE_EXTENSION}:
        args = params.get("args")
        if not isinstance(args, dict):
            raise ConnectionSettingsError("Expected Athena result arguments.")
        connection = Connection.from_rpc(params, require_database=False)
        if action == RESULTS_EXTENSION:
            return queries.recent_results(owner, connection)
        return queries.result_page(owner, connection, args, cancelled)
    if cache is None:
        cache = CatalogCache()
    if action == REFRESH_EXTENSION:
        return _refresh_catalog(params, owner, cancelled, cache)
    try:
        cache.clear(owner)
    except (OSError, sqlite3.Error) as error:
        raise QueryError("Could not clear the local Athena schema cache.") from error
    return {"cleared": True}


def dispatch(request, queries, cancelled, cache=None):
    if "id" not in request:
        return None, False
    request_id = request["id"]
    method = request["method"]
    params = request.get("params", {})
    if not isinstance(params, dict):
        return error_response(request_id, -32602, "Invalid params"), False
    if method == "shutdown":
        return {"jsonrpc": "2.0", "id": request_id, "result": None}, True
    if method not in AWS_METHODS | EMPTY_METADATA | {"initialize", "extension"}:
        return error_response(request_id, -32601, "Method not implemented"), False
    if method in AWS_METHODS and cancelled.is_set():
        return error_response(request_id, -32000, "Athena request was cancelled before contacting AWS."), False
    try:
        if method == "initialize":
            settings = params.get("settings")
            if cache is not None and isinstance(settings, dict):
                value = settings.get("schema_cache_minutes")
                cache.minutes = (DEFAULT_CACHE_MINUTES if value in (None, "") else retention_minutes(value))
            result = None
        elif method == "extension":
            action = params.get("method")
            if not isinstance(action, str) or action not in EXTENSIONS:
                return error_response(request_id, -32601, "Method not implemented"), False
            result = _extension(params, queries, cancelled, cache)
        else:
            result = _dispatch_connection(method, params, queries, cancelled, cache)
    except ConnectionSettingsError as error:
        return error_response(request_id, -32602, str(error)), False
    except QueryError as error:
        return error_response(request_id, -32000, str(error)), False
    except (BotoCoreError, ClientError) as error:
        return error_response(request_id, -32000, aws_message(error)), False
    except Exception:
        return error_response(request_id, -32603, "Athena request failed."), False
    return {"jsonrpc": "2.0", "id": request_id, "result": result}, False


def _dispatch_connection(method, params, queries, cancelled, cache):
    connection = Connection.from_rpc(params, require_database=method not in {"get_catalogs", "get_databases"})
    if method in DISCOVERY:
        return discover(connection, method, params, cache)
    if method in EMPTY_METADATA:
        return []
    if method in {"execute_query", "execute_query_batch"}:
        owner = saved_connection_id(params)

        def invalidate_catalog(sql):
            if not READ_ONLY_SQL.match(sql):
                try:
                    cache.clear(owner)
                except (OSError, sqlite3.Error):
                    pass

        invalidate = invalidate_catalog if cache is not None and owner else None
        if method == "execute_query":
            return queries.execute(connection, params, cancelled, invalidate_catalog=invalidate)
        return execute_batch(queries, connection, params, cancelled, invalidate)
    connection.verify()
    return {"success": True} if method == "test_connection" else None


def serve(reader, writer):
    queries = Queries()
    cache = CatalogCache()
    pending = {}
    pending_lock = Lock()
    output_lock = Lock()

    def send(response):
        if response is not None:
            with output_lock:
                print(json.dumps(response, ensure_ascii=False), file=writer, flush=True)

    def run(request, cancelled):
        try:
            response, _ = dispatch(request, queries, cancelled, cache)
        finally:
            with pending_lock:
                pending.pop(request["id"])
        send(response)

    shutdown_response = None
    with ThreadPoolExecutor(max_workers=AWS_WORKERS) as workers:
        while line := reader.readline(1048577):
            if len(line) > 1048576:
                break
            if not line.strip():
                continue
            request, error = decode(line)
            if error is not None:
                send(error)
                continue
            method = request["method"]
            if "id" not in request:
                params = request.get("params")
                if method == "cancel" and isinstance(params, dict) and "id" in params:
                    target = params["id"]
                    if type(target) in (str, int, type(None)):
                        with pending_lock:
                            if target in pending:
                                pending[target].set()
                continue
            # Local metadata is still available while the catalog is being restored.
            params = request.get("params")
            action = params.get("method") if method == "extension" and isinstance(params, dict) else None
            if method not in AWS_METHODS and (not isinstance(action, str) or action not in AWS_EXTENSIONS):
                response, stop = dispatch(request, queries, Event(), cache)
                if stop:
                    shutdown_response = response
                    break
                send(response)
                continue
            request_id = request["id"]
            with pending_lock:
                if request_id in pending:
                    rejection = "Duplicate request ID."
                elif len(pending) >= MAX_PENDING_AWS_REQUESTS:
                    rejection = "Athena request queue is full. Retry after the catalog has finished loading."
                else:
                    rejection = None
                    cancelled = pending[request_id] = Event()
            if rejection is not None:
                send(error_response(request_id, -32000, rejection))
                continue
            workers.submit(run, request, cancelled)
        with pending_lock:
            for cancelled in pending.values():
                cancelled.set()
    send(shutdown_response)


def main():
    logging.disable(logging.CRITICAL)
    sys.stdin.reconfigure(encoding="utf-8")
    sys.stdout.reconfigure(encoding="utf-8")
    serve(sys.stdin, sys.stdout)
