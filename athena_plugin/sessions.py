"""List and cancel active Amazon Athena query executions as server sessions."""

from datetime import datetime, timezone
import re

from .connection import ConnectionSettingsError
from .query import QueryError


ACTIVE_STATES = frozenset({"QUEUED", "RUNNING"})
BATCH_GET_LIMIT = 50
MAX_LIST_PAGES = 4
SESSION_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")


def validate_session_id(session_id):
    """Ensure session_id is a strict, non-padded Athena query execution ID."""
    if not isinstance(session_id, str) or not SESSION_ID_RE.fullmatch(session_id):
        raise ConnectionSettingsError("Invalid Athena query execution ID.")
    return session_id


def _duration_ms(submitted, now):
    if not isinstance(submitted, datetime):
        return None
    if submitted.tzinfo is None:
        submitted = submitted.replace(tzinfo=timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return max(0, int((now - submitted).total_seconds() * 1000))


def _safe_error_code(entry):
    code = entry.get("ErrorCode") if isinstance(entry, dict) else None
    if isinstance(code, str) and code and code.replace("_", "").isalnum():
        return code
    return "UnknownError"


def _fetch_batch_executions(client, batch, cancelled):
    """Fetch query execution details for one <=50-ID batch, retrying unprocessed IDs once."""
    response = client.batch_get_query_execution(QueryExecutionIds=batch)
    executions = list(response.get("QueryExecutions") or ())
    unprocessed = list(response.get("UnprocessedQueryExecutionIds") or ())
    if not unprocessed:
        return executions

    retry_ids = [
        item["QueryExecutionId"]
        for item in unprocessed
        if isinstance(item, dict) and isinstance(item.get("QueryExecutionId"), str) and item["QueryExecutionId"]
    ]
    if retry_ids:
        if cancelled.is_set():
            raise QueryError("Athena session listing was cancelled.")
        retry_response = client.batch_get_query_execution(QueryExecutionIds=retry_ids)
        executions.extend(retry_response.get("QueryExecutions") or ())
        unprocessed = list(retry_response.get("UnprocessedQueryExecutionIds") or ())

    if unprocessed:
        codes = ", ".join(sorted({_safe_error_code(item) for item in unprocessed}))
        raise QueryError(
            f"Athena could not inspect {len(unprocessed)} query execution(s) ({codes})."
        )
    return executions


def _session_from_execution(execution, active_ids, now):
    status = execution.get("Status") or {}
    state = status.get("State")
    if state not in ACTIVE_STATES:
        return None
    execution_id = execution.get("QueryExecutionId")
    if not isinstance(execution_id, str) or not execution_id:
        return None
    context = execution.get("QueryExecutionContext") or {}
    database = (context.get("Database") or "").strip() or None
    command = (execution.get("StatementType") or "").strip() or "QUERY"
    query = execution.get("Query")
    if not isinstance(query, str) or not query:
        query = None
    return {
        "id": execution_id,
        "user": "",
        "host": None,
        "database": database,
        "command": command,
        "state": state,
        "duration_ms": _duration_ms(status.get("SubmissionDateTime"), now),
        "query": query,
        "is_current": execution_id in active_ids,
    }


def list_sessions(connection, queries, cancelled, *, now=None):
    """Return active (QUEUED/RUNNING) Athena query executions for the connection."""
    if cancelled.is_set():
        raise QueryError("Athena session listing was cancelled.")
    request = {"WorkGroup": connection.workgroup} if connection.workgroup else {}
    execution_ids = []
    seen_ids = set()
    seen_tokens = set()
    with connection.client() as client:
        for _ in range(MAX_LIST_PAGES):
            if cancelled.is_set():
                raise QueryError("Athena session listing was cancelled.")
            page = client.list_query_executions(**request)
            for item in page.get("QueryExecutionIds", ()):
                if isinstance(item, str) and item and item not in seen_ids:
                    seen_ids.add(item)
                    execution_ids.append(item)
            token = page.get("NextToken")
            if not token:
                break
            if token in seen_tokens:
                raise QueryError("Athena returned an invalid query execution token sequence.")
            seen_tokens.add(token)
            request["NextToken"] = token

        if not execution_ids:
            return []

        executions = []
        for start in range(0, len(execution_ids), BATCH_GET_LIMIT):
            if cancelled.is_set():
                raise QueryError("Athena session listing was cancelled.")
            batch = execution_ids[start:start + BATCH_GET_LIMIT]
            executions.extend(_fetch_batch_executions(client, batch, cancelled))

    active_ids = queries.active_execution_ids(connection)
    snapshot_now = now or datetime.now(timezone.utc)
    sessions = []
    for execution in executions:
        session = _session_from_execution(execution, active_ids, snapshot_now)
        if session is not None:
            sessions.append(session)
    return sessions


def cancel_session(connection, session_id, cancelled):
    """Stop an active Athena query execution."""
    validated_id = validate_session_id(session_id)
    if cancelled.is_set():
        raise QueryError("Athena session cancellation was cancelled.")
    with connection.client() as client:
        client.stop_query_execution(QueryExecutionId=validated_id)
    return None
