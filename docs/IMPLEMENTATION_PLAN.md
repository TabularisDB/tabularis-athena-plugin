# First functional release

- Offline discovery is implemented for catalogs, databases, tables, views and
  columns. Athena workgroup scope is carried throughout discovery.
- Verify catalog, database, table, column and view visibility in an explicitly
  designated Athena test environment, including governed AWS Glue catalogs.
- SQL submission, polling and best-effort cancellation are implemented and
  verified offline. Verify final AWS states and permissions with the designated
  profile. Capture Athena error details suitable for the editor.
- The result reader retains execution IDs and page tokens for a bounded time.
  Test live SELECT, no-row, DDL and DML result shapes. Tabularis 0.36.0 pages
  through host-owned snapshots from Run All. A single Run still gets a bounded
  preview pending native support for an explicit execution ID.
- Support the selected workgroup's result configuration and verify the
  documented Amazon S3, Lake Formation and encryption permissions as applicable.
  Start with an AWS SDK named profile and test SSO-derived and assumed roles
  against designated identities.
- Verify a clean desktop install, query paging, export and cancel before release.
  Publish only the capabilities with a corresponding implementation and test.
