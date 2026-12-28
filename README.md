<p align="center">
  <a href="https://tabularis.dev/"><img src="assets/tabularis.png" alt="Tabularis" width="96" height="96"></a>
  <a href="https://aws.amazon.com/athena/"><img src="assets/amazon-athena.svg" alt="Amazon Athena" width="96" height="96"></a>
</p>

# Amazon Athena for Tabularis

[![GitHub release](https://img.shields.io/github/v/release/TabularisDB/tabularis-athena-plugin)](https://github.com/TabularisDB/tabularis-athena-plugin/releases/latest)
[![Tabularis 0.36.0 or later](https://img.shields.io/badge/Tabularis-0.36.0%2B-6366f1?style=flat)](https://github.com/TabularisDB/tabularis/releases)
[![CPython 3.11 through 3.15](https://img.shields.io/badge/CPython-3.11--3.15-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/downloads/)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue?style=flat)](LICENSE)

Browse [Amazon Athena](https://aws.amazon.com/athena/) databases, tables, views,
and columns in [Tabularis](https://tabularis.dev/). Run SQL in the editor and
inspect results using the AWS region, workgroup, catalog, and named AWS profile
you select for each connection.

## Features

- **Catalog explorer** lists databases in the selected catalog, separates tables
  from views, and shows column types and partition keys.
- **Local schema cache** keeps catalog metadata across restarts for 30 minutes
  by default. Clear it for the active Athena connection from the explorer.
- **SQL editor** submits queries to Athena and displays a bounded result preview.
  Cancellation requests Athena to stop the running query.
- **AWS authentication** supports named profiles for IAM Identity Center (SSO)
  and AssumeRole, as well as manual IAM access keys and temporary STS credentials.
- **Result paging over JSON-RPC** reads retained results by execution ID. The
  Tabularis 0.36.0 desktop editor pages locally through the captured results
  of **Run All**. A single **Run** displays a bounded preview.
- **Athena full results** browses the retained execution beyond the editor
  preview and prepares a complete CSV for files up to 64 MiB.
- **Server sessions** lists active (`QUEUED` and `RUNNING`) Athena query
  executions in the configured workgroup and cancels running queries from the
  Tabularis **Sessions** view.

## Installation

You need **Tabularis 0.36.0 or later** and **standard CPython 3.11 through 3.15**
for your operating system and architecture. Packages are built for macOS and
Linux on ARM64 and x64, and Windows on x64. To install manually, follow the
steps below.

1. Download the `amazon-athena-<version>-<platform>-<architecture>.zip` for
   your platform from [GitHub Releases](https://github.com/TabularisDB/tabularis-athena-plugin/releases),
   or [build it from source](#build-and-test).
2. Close Tabularis. Extract the **contents** of the ZIP directly into the folder
   for your OS. The hidden `.tabularium` manifest and `plugin.py` should sit at
   the top level of `amazon-athena`, alongside `_vendor/` and `ui/`.

   | OS | Plugin folder |
   | --- | --- |
   | macOS | `~/Library/Application Support/tabularis/plugins/drivers/amazon-athena/` |
   | Linux | `~/.local/share/tabularis/plugins/drivers/amazon-athena/` |
   | Windows | `%APPDATA%\tabularis\plugins\drivers\amazon-athena\` |

3. Reopen Tabularis and enable **Amazon Athena** in **Settings → Plugins** if the
   app uses an explicit list of enabled drivers. If Tabularis selects an
   unsupported interpreter, set **Interpreter** for Amazon Athena to the full
   path of a supported CPython executable, then restart Tabularis.
4. Open **Add Connection → Amazon Athena** and fill in the fields below.

For the installed folder layout, see the [Tabularis plugin documentation](https://tabularis.dev/wiki/plugins#directory-structure).

## Connection configuration

| Field | Value |
| --- | --- |
| Authentication | **Identity Center (SSO)** for named AWS profiles or **IAM access keys** for manual keys and STS credentials. |
| AWS region | Region containing the workgroup and catalog, such as `eu-west-1`. |
| Workgroup | An enabled Athena SQL workgroup with a configured query result destination. With a named AWS profile, click **List workgroups** after entering the profile and region, or type the name directly. |
| Data catalog | Catalog to browse. An empty field uses `AwsDataCatalog`. |
| Database | Initial Athena database for the connection. |

### Identity Center (SSO)

Enter the name of a profile from your local AWS configuration. For IAM Identity
Center, sign in with the AWS CLI before connecting. Replace `athena-test` with
the authorized test profile name.

```sh
aws sso login --profile athena-test
```

Workgroup discovery requires `athena:ListWorkGroups`. You can still enter the
workgroup by name when your profile cannot list it. [ListWorkGroups API](https://docs.aws.amazon.com/athena/latest/APIReference/API_ListWorkGroups.html)

### IAM access keys

Enter the access key ID and secret access key. For temporary STS credentials,
include the session token and replace the credentials when they expire. On
save, Tabularis stores these fields in the system keychain. Use a named profile
explicitly authorized for any live verification. Enter the workgroup name
manually when using access keys.

**Test Connection** reads the selected workgroup and database metadata.
Catalog browsing also needs the Athena metadata permissions and the applicable
Glue or Lake Formation grants. Running SQL requires the workgroup's Athena
query permissions, access to the data sources, and permissions for its result
storage and encryption. With customer-managed S3 results this includes access
to the results bucket. [Athena permissions](https://docs.aws.amazon.com/service-authorization/latest/reference/list_athena.html) · [Query result configuration](https://docs.aws.amazon.com/athena/latest/ug/querying.html)

### Schema cache

Set **Schema cache retention (minutes)** under **Settings → Plugins → Amazon
Athena**. To override it on one saved connection, open **Advanced** in the
connection form. Enter **0** to disable caching at that level.

After an external schema change, select the saved Athena connection, click
**Clear schema cache** below the connection name in the explorer. The action
clears metadata for that connection and then reads the configured catalog's
database list and the active database's tables and views from Athena. Use
the explorer's refresh controls to display the updated metadata.
SQL that may change the catalog also invalidates the connection's cache
automatically.

The cache contains catalog, database, table, view, and column metadata. The
driver checks the AWS identity and scopes its cache to the current credentials
and Athena endpoint. If identity verification is unavailable, the driver reads
metadata directly from Athena. [AWS STS GetCallerIdentity](https://docs.aws.amazon.com/STS/latest/APIReference/API_GetCallerIdentity.html)

### Full results and CSV export

After running a query, open **Athena full results** below the connection name
in the explorer. This opens a separate editor tab. If the tab is already open,
click **Refresh results** after running another query.
Select the recent execution by time, database, and ID prefix. Use **Previous**
and **Next** to browse the original result, or choose **Prepare full CSV**
followed by **Save CSV**. Export reads the same execution from the beginning
through its last page. [Athena GetQueryResults](https://docs.aws.amazon.com/athena/latest/APIReference/API_GetQueryResults.html)

The panel lists executions from the current saved connection for up to
10 minutes or until the driver restarts or evicts the result. Tabularis
limits plugin file saves to 64 MiB. The panel reports an error if the complete
CSV exceeds that size or a page cannot be retrieved.

### Server sessions

Open the **Sessions** view for an Athena connection to monitor and cancel
active queries:

- `list_server_sessions` calls `athena:ListQueryExecutions` (scoped to the
  configured workgroup, or `primary` when no workgroup is set, scanning up to
  4 pages / 200 recent executions) and `athena:BatchGetQueryExecution` in
  batches of up to 50 IDs, returning only `QUEUED` and `RUNNING` query
  executions. Queries started by this Tabularis plugin process are marked as
  current.
- `cancel_server_session` validates the query execution ID and calls
  `athena:StopQueryExecution` to stop the query (subject to the caller's IAM
  permissions, not limited to a single workgroup).
- `terminate_server_session` returns JSON-RPC error `-32601` because Amazon
  Athena queries are serverless executions without persistent server
  connections; use **Cancel** (`cancel_server_session`) instead of
  **Terminate**.

Required IAM actions for the **Sessions** view:

- `athena:ListQueryExecutions`
- `athena:BatchGetQueryExecution`
- `athena:StopQueryExecution`

## Build and test

Install Node.js 22 and [uv](https://docs.astral.sh/uv/).
From the repository root, run:

```sh
uv python install 3.11 3.12 3.13 3.14 3.15
uv sync --locked --python 3.13
npm --prefix ui ci
uv run --locked --python 3.13 python scripts/build.py
```

The build checks the manifest, runs the Python and React tests, type-checks and
bundles the UI extensions, and smoke-tests the same ZIP with all five Python
versions. It writes the platform ZIP, SHA-256 checksum, and
`default.tabularium` to `dist/`. Test suites use SDK fixtures and require no
AWS account access.

## How it works

Tabularis runs `plugin.py` in a child process and exchanges JSON-RPC 2.0 messages
over stdio. The driver uses the Athena HTTPS APIs through Boto3 and honors the
selected workgroup's result configuration. An ID-aware RPC client can pass the
returned `execution_id` with the original `limit` and `session_id` to
`execute_query` to read pages from the same Athena execution. [Athena result API](https://docs.aws.amazon.com/athena/latest/APIReference/API_GetQueryResults.html)

For desktop paging, use **Run All** with at least two statements and set a
result page size. The driver returns up to 1,000 captured rows per statement.
Tabularis pages through those rows locally, including when returning to page 1.

See the [implementation plan](docs/IMPLEMENTATION_PLAN.md) for the remaining
verification work.

## License

[Apache License 2.0](LICENSE). See [image credits](assets/NOTICE.md) for the logos.
