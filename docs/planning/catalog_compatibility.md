# P1.5a — Catalog/Delta reader compatibility

Accepted slice: Spark 3.5.3 / Delta 3.2.0 writes to isolated S3-compatible storage;
Hive Metastore 3.1.3 persists metadata in PostgreSQL 16.16; Trino 484 reads exact
BIGINT/UTC values and sees a subsequent Delta append. Metadata/readback also
survived restart. This is one P1.5 subgate, not full-stack acceptance.

## Reproduce

Images must exist locally. Candidate digests/versions are in
`docker/catalog/candidates.json`; remote references use immutable digests.
HMS is a local build from an immutable 3.1.3 base and SHA256-checked JDBC 42.7.12:

```powershell
docker build -f docker/catalog/Dockerfile.hms -t digital-payments-hms:p1.5 .
if ($LASTEXITCODE -ne 0) { throw 'HMS candidate build failed' }
& .venv-app/Scripts/python.exe scripts/accept_catalog.py --output data/compatibility/UNIQUE-ATTEMPT
if ($LASTEXITCODE -ne 0) { throw 'Catalog gate failed; inspect private diagnostics, retain evidence' }
```

Pull remote images by the matrix's digests if absent. A local rebuild can have a
different image ID/provenance; the helper refuses an identity mismatch. Review and
revalidate a changed candidate explicitly before replacing its recorded identity.
Do not silently point this fixture at a new latest tag to bypass a failed gate.
Image identity and fixture-source hashes are checked before startup. Git attributes
keep the catalog source paths LF on checkout; generated private runtime properties
are separately LF-normalized before mounting into Linux services.
Candidate matrix is not the final P1.5 version freeze: writer/dbt, auth/delegation,
application and model compatibility remain outstanding.

The helper creates fresh UUID-scoped fixture volumes/network. It never mounts
existing lakehouse or recovery volumes. New credentials, JDBC XML, PostgreSQL
bootstrap SQL, Trino catalog and fixture.env stay in ignored `data/compatibility`.
Never print those private files or resolved Compose config. Only safe report JSON
is copied into evidence. Fixture services stop in finally; volumes, attempts and
diagnostics remain, with no prune or source reset.

## Important implementation details

- The base HMS image includes JDBC 9.4 and a tracing entrypoint. The candidate
  removes that JDBC jar, adds the checksum-pinned driver, and uses a non-tracing
  entrypoint with schema-info/init checks. PostgreSQL has a separate non-superuser
  `hms` owner role/database; bootstrap credentials are confined to initialization.
- HMS needs filesystem support when registering `s3://` locations. It uses its own
  bundled Hadoop 3.1.0 S3A/AWS jars and private filesystem properties. Spark's
  Hadoop jars are not copied into the HMS process.
- Trino enables the native S3 filesystem and the Delta register-table procedure
  for this administrative fixture. Schema/table registration is metadata-only;
  Spark remains the Delta writer. BIGINT max and UTC values are compared exactly
  before/after append, including the SQL type `bigint`.
- Runtime properties/JVM files are LF-normalized. Windows CRLF made the image's
  literal shell health parser read `8080\r`, even while JVM SQL service worked.
  Successful SQL alone did not satisfy final health acceptance; restart/health
  was checked separately after the fix.
- Only `SERVER_STARTING_UP` is retried as transient readiness, with a finite bound.
  Other query errors fail. Failed attempts are not changed into skips.

## Security/resource boundary

This fixture is trusted-administrator-only: HTTP loopback Trino, no consumer auth,
no persona row filters or Superset delegation yet. `X-Trino-User=fixture-admin`
is a client assertion, not proof of authentication. Do not expose it to end users.
Private fixture storage credentials are not the production scoped identities.

The observed four-service memory sample was roughly 1.41 GiB; the transient Spark
writer was already finished. It is not a peak, full-topology or 24 GiB acceptance
measurement. Host Docker allocation was about 15.5 GiB; resources for the eventual
complete stack still need combined measurement. Retained failed attempts use disk.

Next P1.5 work: authenticated principals/scopes and audit identity, Spark Thrift/dbt
repeatability, Superset delegation, Django auth skeleton, a free Google tool cycle/
quota test and full candidate/resource freeze. The user's key is now configured;
presence has been verified privately, but no model/quota claim is made here.

[Evidence](../evidence/P1.5/2026-12-04-catalog.md) ·
[Learning](../learning/P1.5/2026-12-04-catalog.md).
