"""Run Athena SQL and read retained results by execution ID."""

from collections import OrderedDict
from dataclasses import dataclass, field
from threading import Lock
from time import monotonic
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError

from .connection import ConnectionSettingsError


RESULT_TTL = 600
RESULT_CAPACITY = 32
MAX_RESULT_PAGES = 1000
MAX_RESULT_ROWS = 1000
QUERY_TIMEOUT = 90


class QueryError(RuntimeError):
    """An Athena query could not be completed or read."""


@dataclass
class ResultCursor:
    scope: tuple[bool, str, str, str, str, str]
    session_id: str | None
    execution_id: str
    size: int
    statistics: dict
    expires: float = field(default_factory=lambda: monotonic() + RESULT_TTL)
    pages: dict[int, str | None] = field(default_factory=lambda: {1: None})
    columns: list = field(default_factory=list)
    lock: Lock = field(default_factory=Lock)

    def read(self, client, page, cancelled):
        with self.lock:
            if self.expires <= monotonic():
                raise QueryError("Athena results expired. Run the SQL again to create a new result.")
            if page not in self.pages:
                raise QueryError("That Athena result page is unavailable. Read preceding pages first.")
            token = self.pages[page]
            seen = set()
            rows = []
            columns = self.columns
            affected_rows = 0
            header = page == 1
            while True:
                if cancelled.is_set():
                    raise QueryError("Athena result retrieval was cancelled.")
                request = {"QueryExecutionId": self.execution_id,
                           "MaxResults": min(1000, self.size - len(rows) + int(header))}
                if token is not None:
                    request["NextToken"] = token
                response = client.get_query_results(**request)
                result = response.get("ResultSet", {})
                columns = result.get("ResultSetMetadata", {}).get("ColumnInfo") or columns
                affected_rows = response.get("UpdateCount", affected_rows)
                batch = result.get("Rows", [])
                if header and batch and columns:
                    batch = batch[1:]
                    header = False
                rows.extend([
                    [cell.get("VarCharValue") for cell in row.get("Data", ())]
                    for row in batch
                ])
                token = response.get("NextToken")
                if not token or len(rows) >= self.size:
                    break
                if token in seen or len(seen) >= MAX_RESULT_PAGES:
                    raise QueryError("Athena returned an invalid result token sequence.")
                seen.add(token)
            self.columns = columns
            if token and page < MAX_RESULT_PAGES:
                self.pages[page + 1] = token
            return {
                "columns": [column.get("Label") or column["Name"] for column in columns],
                "column_types": [column["Type"] for column in columns],
                "rows": [(row + [None] * len(columns))[:len(columns)] for row in rows],
                "affected_rows": affected_rows,
                "server_time_ms": self.statistics.get("EngineExecutionTimeInMillis"),
                "query_statistics": self.statistics,
                "truncated": bool(token), "pagination": None,
                "execution_id": self.execution_id,
            }


class Queries:
    """Keep a bounded set of result cursors for this plugin process."""

    def __init__(self):
        self._cursors = OrderedDict()
        self._lock = Lock()

    def execute(self, connection, params, cancelled, *, snapshot=False, invalidate_catalog=None):
        page = params.get("page", 1)
        size = params.get("limit")
        if size in (None, 0) and not isinstance(size, bool):
            size = MAX_RESULT_ROWS if snapshot else 100
        if type(size) is not int or size < 1:
            raise ConnectionSettingsError("Query limit must be a positive integer.")
        size = min(size, MAX_RESULT_ROWS)
        if type(page) is not int or page < 1:
            raise ConnectionSettingsError("Query page must be a positive integer.")
        session_id = params.get("session_id")
        if session_id is not None and not isinstance(session_id, str):
            raise ConnectionSettingsError("Invalid query session ID.")
        execution_id = params.get("execution_id")
        if "execution_id" in params or page != 1:
            if not isinstance(execution_id, str) or not execution_id:
                raise QueryError("Paging requires the original Athena execution ID.")
            with self._lock:
                cursor = self._cursors.get(execution_id)
            if cursor is None or cursor.scope != connection.result_scope() or cursor.session_id != session_id:
                raise QueryError("The Athena result is unavailable for this connection and session.")
            if cursor.size != size:
                raise QueryError("Use the original page size when reading Athena results.")
            with connection.client() as client:
                result = cursor.read(client, page, cancelled)
            result["pagination"] = {"page": page, "page_size": size, "total_rows": None,
                                    "has_more": result["truncated"] and page < MAX_RESULT_PAGES}
            return result

        query = params.get("query")
        if not isinstance(query, str) or not query.strip():
            raise ConnectionSettingsError("SQL text is required.")
        if params["params"].get("read_only"):
            raise QueryError("The Athena driver cannot enforce read-only SQL for this connection.")
        if cancelled.is_set():
            raise QueryError("Athena request was cancelled before submission.")
        with connection.client() as client:
            try:
                execution_id, stats = self._run(client, connection, query, cancelled)
            finally:
                if invalidate_catalog is not None:
                    invalidate_catalog(query)
            cursor = ResultCursor(connection.result_scope(), session_id, execution_id, size, stats)
            result = cursor.read(client, 1, cancelled)
        with self._lock:
            self._cursors[execution_id] = cursor
            while len(self._cursors) > RESULT_CAPACITY:
                self._cursors.popitem(last=False)
        if snapshot and result["columns"]:
            # Run All keeps its result rows and slices the pages in the host.
            result["pagination"] = {
                "page": 1,
                "page_size": size,
                "total_rows": None if result["truncated"] else len(result["rows"]),
                "has_more": result["truncated"],
            }
        # A single run omits native pagination because the host sends no execution ID.
        return result

    @staticmethod
    def _run(client, connection, query, cancelled):
        deadline = monotonic() + QUERY_TIMEOUT
        try:
            execution_id = client.start_query_execution(
                QueryString=query, ClientRequestToken=uuid4().hex,
                QueryExecutionContext={"Catalog": connection.catalog, "Database": connection.database},
                WorkGroup=connection.workgroup,
            )["QueryExecutionId"]
        except ClientError as error:
            if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) < 500:
                raise
            raise QueryError("Athena did not confirm submission. Check workgroup history before retrying.") from error
        except BotoCoreError as error:
            raise QueryError("Athena did not confirm submission. Check workgroup history before retrying.") from error
        delay = 0.25
        while monotonic() < deadline and not cancelled.is_set():
            try:
                execution = client.get_query_execution(QueryExecutionId=execution_id)["QueryExecution"]
            except (ClientError, BotoCoreError) as error:
                Queries._stop(client, execution_id, "Athena could not verify query state", error)
            status = execution["Status"]["State"]
            if status == "SUCCEEDED":
                stats = execution.get("Statistics", {})
                return execution_id, {
                    field_name: stats[field_name] for field_name in (
                        "EngineExecutionTimeInMillis", "TotalExecutionTimeInMillis", "DataScannedInBytes",
                    ) if field_name in stats
                }
            if status in {"FAILED", "CANCELLED"}:
                raise QueryError(f"Athena execution {execution_id} finished with state {status}. See workgroup history.")
            cancelled.wait(min(delay, max(0, deadline - monotonic())))
            delay = min(delay * 2, 2.0)
        reason = "Athena query was cancelled" if cancelled.is_set() else "Athena query timed out"
        Queries._stop(client, execution_id, reason)

    @staticmethod
    def _stop(client, execution_id, reason, cause=None):
        try:
            client.stop_query_execution(QueryExecutionId=execution_id)
        except (BotoCoreError, ClientError) as error:
            raise QueryError(f"{reason}. Cancellation of {execution_id} is unconfirmed. Check workgroup history.") from error
        raise QueryError(f"{reason}. Stop requested for {execution_id}. Check workgroup history for the final state.") from cause
