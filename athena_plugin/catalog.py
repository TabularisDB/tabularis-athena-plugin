"""Discover Athena metadata through the selected workgroup and catalog."""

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


def discover(connection, method, params):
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

    with connection.client() as client:
        if method == "get_catalogs":
            return sorted(item["CatalogName"] for item in
                          _items(client, "list_data_catalogs", "DataCatalogsSummary", **request))
        if method == "get_databases":
            return sorted(item["Name"] for item in
                          _items(client, "list_databases", "DatabaseList", **request))
        if method in {"get_columns", "get_view_columns"}:
            return _columns(client.get_table_metadata(**request)["TableMetadata"])
        tables = _items(client, "list_table_metadata", "TableMetadataList", **request)
        if method == "get_views":
            return sorted(
                ({"name": table["Name"], "definition": None} for table in tables if _is_view(table)),
                key=lambda table: table["name"],
            )
        return sorted(
            ({"name": table["Name"], "schema": None,
              "comment": table.get("Parameters", {}).get("comment")}
             for table in tables if not _is_view(table)),
            key=lambda table: table["name"],
        )
