# First functional release

- Offline discovery is implemented for catalogs, databases, tables, views and
  columns. Athena workgroup scope is carried throughout discovery.
- Verify catalog, database, table, column and view visibility in an explicitly
  designated Athena test environment, including governed AWS Glue catalogs.
- The desktop Stop button reached the final `CANCELLED` state in Athena
  during live QA. Verify error messages for failed queries and denied Stop
  permissions.
- The result reader retains execution IDs and page tokens for a bounded time.
  Test live SELECT, no-row, DDL and DML result shapes. Tabularis 0.36.0 pages
  through host-owned snapshots from Run All. A single Run still gets a bounded
  preview. The Athena full results tab reads the original execution, and
  live QA verified a 1,200-row CSV export with one query submission.
- Support the selected workgroup's result configuration and verify the
  documented Amazon S3, Lake Formation and encryption permissions as applicable.
  Start with an AWS SDK named profile and test SSO-derived and assumed roles
  against designated identities.
- Verify a clean desktop install before release. Publish capabilities with
  a corresponding implementation and test.
