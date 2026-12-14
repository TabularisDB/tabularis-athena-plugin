"""Discover Athena metadata through the selected workgroup and catalog."""

from .catalog_cache import retention_minutes, saved_connection_id
from .connection import ConnectionSettingsError


def _items(client, operation, field, **request):
    for page in client.get_paginator(operation).paginate(**request):
        yield from page.get(field, ())


def _is_view(table):
    return table.get("TableType", "").upper() in {"VIEW", "VIRTUAL_VIEW", "MATERIALIZED_VIEW"}


def _columns(table):
    columns = {}
    for column in [*table.get("Columns", ()), *table.get("PartitionKeys", ())]:
        name = column["Name"]
        columns.setdefault(name, {
            "name": name, "data_type": column["Type"], "comment": column.get("Comment"),
            "is_pk": False, "is_nullable": True, "is_auto_increment": False,
        })
    return list(columns.values())


def list_workgroups(connection, cancelled):
    with connection.client() as client:
        names = set()
        request = {}
        while not cancelled.is_set():
            page = client.list_work_groups(**request)
            names.update(group["Name"] for group in page.get("WorkGroups", ())
                         if group.get("State") == "ENABLED")
            token = page.get("NextToken")
            if not token:
                return sorted(names)
            request["NextToken"] = token
    return None


def discover(connection, method, params, cache=None):
    request = {"WorkGroup": connection.workgroup}
    if method != "get_catalogs":
        request["CatalogName"] = connection.catalog
    if method not in {"get_catalogs", "get_databases"}:
        request["DatabaseName"] = connection.database
    if method in {"get_columns", "get_view_columns"}:
        name = params.get("table")
        if method == "get_view_columns":
            name = params.get("view_name", name)
        if not isinstance(name, str) or not name.strip():
            raise ConnectionSettingsError("A table or view name is required.")
        request["TableName"] = name

    operation = {
        "get_catalogs": "list_data_catalogs", "get_databases": "list_databases",
        "get_columns": "get_table_metadata", "get_view_columns": "get_table_metadata",
    }.get(method, "list_table_metadata")

    def fetch(client):
        if operation == "list_data_catalogs":
            return sorted(item["CatalogName"] for item in
                          _items(client, operation, "DataCatalogsSummary", **request))
        if operation == "list_databases":
            return sorted(item["Name"] for item in
                          _items(client, operation, "DatabaseList", **request))
        if operation == "get_table_metadata":
            return _columns(client.get_table_metadata(**request)["TableMetadata"])
        return sorted(
            ({"name": table["Name"], "is_view": _is_view(table),
              "comment": table.get("Parameters", {}).get("comment")}
             for table in _items(client, operation, "TableMetadataList", **request)),
            key=lambda table: table["name"],
        )

    owner = saved_connection_id(params)
    minutes = 0
    if cache is not None and owner:
        override = params["params"]["extra"].get("schema_cache_minutes")
        minutes = cache.minutes if override in (None, "") else retention_minutes(override)
    if minutes:
        result = cache.load(owner, connection, (operation, request), fetch, minutes)
    else:
        with connection.client() as client:
            result = fetch(client)
    if method == "get_views":
        return [{"name": table["name"], "definition": None} for table in result if table["is_view"]]
    if method == "get_tables":
        return [{"name": table["name"], "schema": None, "comment": table["comment"]}
                for table in result if not table["is_view"]]
    return result
