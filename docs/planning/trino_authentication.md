# P1.5b authenticated Trino reader fixture

Status: accepted locally on 2026-12-04. This extends the [catalog gate](catalog_compatibility.md)
with HTTPS password authentication, separate row scopes and correlated query events.
Full P1.5 remains PARTIAL; Superset viewer delegation is a separate gate.

## Boundary and behavior

`scripts/accept_trino_auth.py` requires an accepted, stopped catalog fixture under
ignored `data/compatibility`. It checks the four local image IDs against the candidate
matrix, starts only that fixture's PostgreSQL/HMS/MinIO, and creates a separate
Trino/audit Compose project. The administrative Trino and Spark writer stay stopped.
Original and adopted deployment volumes are not mounted or changed.

The JDK inside the pinned Trino image generates a seven-day localhost certificate.
The Python SQL client trusts that certificate explicitly and verifies its hostname.
Only a random loopback HTTPS port is published. HTTP remains private for discovery;
client SQL over HTTP is denied. Do not enable insecure password authentication.

Two generated fixture passwords are hashed using Trino 484's supported PBKDF2-HMAC-SHA1
format with random salts and 600,000 iterations. Cleartext passwords, keystore,
internal shared secret and audit token remain in ignored private fixture files.
These are synthetic probe identities, not final business-role definitions.

| Principal | Allowed table | Row filter | Privileges |
| --- | --- | --- | --- |
| ops | lake.compat.payments | id = 1 | SELECT |
| finance | lake.compat.payments | id = 2 | SELECT |

File-based system access control restricts catalog access to read-only, denies
impersonation, and binds principal to username. Row filters apply at the engine,
including when a submitted predicate asks for the other user's row. Registration
procedures are disabled on this reader. Both INSERT and system catalog reads were
denied for both principals.

## Audit evidence

The Trino HTTP event listener POSTs completed query events to a token-protected
collector on an internal network. No collector port is published. The collector
appends/fsyncs only query ID, authenticated principal, effective user, state, error
code and receipt time. It discards SQL, results, addresses and failure messages.
Acceptance requires seven specific query IDs to arrive with the expected identity
and outcome, including denied impersonation (`principal=ops`, requested `user=finance`).

The listener is asynchronous. This fixture does not provide immutable audit storage,
fail-closed query execution on audit outage, or an authentication-failure audit log.
Requests rejected before query creation do not have completed-query events.
The collector is a test service; HTTP/token isolation is not a production mTLS claim.

## Reproduction

Prerequisites: accepted catalog fixture and images, source fixture stopped, authorized
Docker visibility. Use a NEW output directory; never delete prior attempts to rerun.

```powershell
.venv-app/Scripts/python.exe scripts/accept_trino_auth.py --catalog data/compatibility/p15-catalog-03 --output data/compatibility/p15-auth-NEXT
.venv-app/Scripts/python.exe -m pytest tests/unit --fail-on-skip -q
```

The helper stops its services and the three source backend services on exit, retaining
volumes/config/evidence. Do not print private env/config/credentials or raw Docker config.
Keep the accepted catalog private directory with its named volumes for reproduction.

See [evidence](../evidence/P1.5/2026-12-04-trino-auth.md) and the
[Vietnamese learning note](../learning/P1.5/2026-12-04-trino-auth.md).
Next: Spark Thrift/dbt rerun; then Superset delegation, Django authentication,
Google free model/tool/quota acceptance and the full version/resource freeze.
