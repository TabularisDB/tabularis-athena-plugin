"""Serve Athena methods over newline-delimited JSON-RPC."""
import json
import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from time import monotonic

from botocore.exceptions import BotoCoreError, ClientError, ProfileNotFound

from .catalog import discover
from .connection import Connection, ConnectionSettingsError
from .query import Queries, QueryError


DISCOVERY = {"get_catalogs", "get_databases", "get_tables", "get_views", "get_columns", "get_view_columns"}
EMPTY_METADATA = {"get_schemas", "get_indexes", "get_foreign_keys", "get_routines", "get_triggers"}
AWS_METHODS = DISCOVERY | {"test_connection", "ping", "execute_query", "execute_query_batch"}
AWS_WORKERS = 4
MAX_PENDING_AWS_REQUESTS = 64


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


def execute_batch(queries, connection, params, cancelled):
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
            result = queries.execute(connection, params | {"query": sql}, cancelled, snapshot=True)
        except (ConnectionSettingsError, QueryError) as failure:
            error = str(failure)
        except (BotoCoreError, ClientError) as failure:
            error = aws_message(failure)
        results.append({"result": result, "error": error, "execution_time_ms": (monotonic() - started) * 1000})
    return results


def dispatch(request, queries, cancelled):
    if "id" not in request:
        return None, False
    request_id = request["id"]
    method = request["method"]
    params = request.get("params", {})
    if not isinstance(params, dict):
        return error_response(request_id, -32602, "Invalid params"), False
    if method in ("initialize", "shutdown"):
        return {"jsonrpc": "2.0", "id": request_id, "result": None}, method == "shutdown"
    if method not in AWS_METHODS | EMPTY_METADATA:
        return error_response(request_id, -32601, "Method not implemented"), False
    if method in AWS_METHODS and cancelled.is_set():
        return error_response(request_id, -32000, "Athena request was cancelled before contacting AWS."), False
    try:
        connection = Connection.from_rpc(params, require_database=method not in {"get_catalogs", "get_databases"})
        if method in DISCOVERY:
            result = discover(connection, method, params)
        elif method in EMPTY_METADATA:
            result = []
        elif method == "execute_query":
            result = queries.execute(connection, params, cancelled)
        elif method == "execute_query_batch":
            result = execute_batch(queries, connection, params, cancelled)
        else:
            connection.verify()
            result = {"success": True} if method == "test_connection" else None
    except ConnectionSettingsError as error:
        return error_response(request_id, -32602, str(error)), False
    except QueryError as error:
        return error_response(request_id, -32000, str(error)), False
    except (BotoCoreError, ClientError) as error:
        return error_response(request_id, -32000, aws_message(error)), False
    except Exception:
        return error_response(request_id, -32603, "Athena request failed."), False
    return {"jsonrpc": "2.0", "id": request_id, "result": result}, False


def serve(reader, writer):
    queries = Queries()
    pending = {}
    pending_lock = Lock()
    output_lock = Lock()

    def send(response):
        if response is not None:
            with output_lock:
                print(json.dumps(response, ensure_ascii=False), file=writer, flush=True)

    def run(request, cancelled):
        try:
            response, _ = dispatch(request, queries, cancelled)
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
            if method not in AWS_METHODS:
                response, stop = dispatch(request, queries, Event())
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
