# Athena development handoff

The plugin is developed on `main` with `origin` set to
`git@github.com:TabularisDB/tabularis-athena-plugin.git`.
The plugin ID is `amazon-athena`. The initial scaffold uses CPython 3.13,
boto3, the Tabularis 0.36.0 JSON-RPC contract and a React connection form.
The ZIP contains `plugin.py`, locked dependencies, the manifest and the UI.

The workgroup and database checks use an explicit named AWS profile. The
offline SDK stub verifies both requests and their parameters. Six Python
tests, one React test, type checking, the macOS ARM64 build and the packaged
stdio smoke passed. The build was run in a staging directory and the archive
was copied alongside the source. AWS and the real desktop form were not tested.
The npm install reported four development dependency audit findings. Review
their applicability before preparing a release.

The current build implements metadata discovery, SQL execution, cancellation,
and result paging by execution ID. Tabularis pages locally through the
bounded snapshots returned by Run All. The connection form supports named
AWS profiles and keychain-backed IAM access keys or temporary STS credentials.

The macOS ARM64 package passed its stdio smoke. The installed Tabularis 0.36.0
binary also listed fixture databases and tables and described a table over its
MCP interface with SDK network transport disabled. The local driver was
installed and enabled with Python 3.13. The user confirmed reading a table,
Run All pagination, workgroup discovery with a named AWS profile, and saving
CSV from the Athena full results tab. A live test with the installed driver
read and exported 1,200 synthetic rows from one Athena execution. A separate
desktop test confirmed that Stop produced the final `CANCELLED` state in
Athena. See the [implementation plan](IMPLEMENTATION_PLAN.md) for the
remaining release checks.
