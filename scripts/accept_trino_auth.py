"""P1.5b HTTPS/password scopes/audit against an accepted, stopped catalog fixture.

Start only PG/HMS/MinIO of the supplied fixture; never its unauthenticated Trino
or Spark writer. Stop both projects on exit, preserve all data and diagnostics.
"""

import argparse
import base64
import hashlib
import json
import os
import secrets
import shutil
import ssl
import subprocess
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit


def write(path, text):
    path.write_bytes(text.replace("\r\n", "\n").encode())


def policy():
    return {
        "principals": [{"principal": "(.*)", "principal_to_user": "$1", "allow": True}],
        "impersonation": [{"original_user": ".*", "new_user": ".*", "allow": False}],
        "catalogs": [{"user": "ops|finance", "catalog": "lake", "allow": "read-only"}],
        "tables": [
            {
                "user": user,
                "catalog": "lake",
                "schema": "compat",
                "table": "payments",
                "privileges": ["SELECT"],
                "filter": f"id = {number}",
            }
            for user, number in [("ops", 1), ("finance", 2)]
        ],
    }


class QueryError(RuntimeError):
    def __init__(self, result):
        self.query_id = result["id"]
        self.name = result["error"]["errorName"]
        super().__init__(self.name)


class Client:
    def __init__(self, port, certificate, passwords):
        self.endpoint = f"https://127.0.0.1:{port}"
        self.context = ssl.create_default_context(cafile=str(certificate))
        self.passwords = passwords

    def sql(
        self, text, user="ops", *, password=None, asserted_user=None, authenticate=True
    ):
        headers = {"X-Trino-User": asserted_user or user, "X-Trino-Time-Zone": "UTC"}
        if authenticate:
            credentials = (
                f"{user}:{password if password is not None else self.passwords[user]}"
            )
            headers["Authorization"] = (
                "Basic " + base64.b64encode(credentials.encode()).decode()
            )
        request = urllib.request.Request(
            self.endpoint + "/v1/statement", data=text.encode(), headers=headers
        )
        rows, deadline = [], time.monotonic() + 30
        while time.monotonic() < deadline:
            with urllib.request.urlopen(
                request, context=self.context, timeout=10
            ) as response:
                result = json.load(response)
            if "error" in result:
                raise QueryError(result)
            rows.extend(result.get("data", []))
            if not result.get("nextUri"):
                return result["id"], rows
            target = urlsplit(result["nextUri"])
            # Only poll the original verified TLS endpoint, never forward credentials.
            request = urllib.request.Request(
                self.endpoint
                + target.path
                + ("?" + target.query if target.query else ""),
                headers=headers,
            )
            time.sleep(0.05)
        raise TimeoutError("Query exceeded 30 seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    catalog, output = args.catalog.resolve(), args.output.resolve()
    private = root / "data/compatibility"
    if not catalog.is_relative_to(private) or not output.is_relative_to(private):
        raise ValueError("Use private data/compatibility paths")
    accepted = json.loads((catalog / "result.json").read_text())
    if accepted["status"] != "PASS" or not accepted.get("services_stopped"):
        raise ValueError("Source must be an accepted, stopped catalog fixture")
    project = accepted["project"]
    if not project.startswith("dp-catalog-"):
        raise ValueError("Not a catalog fixture project")
    env = os.environ.copy()
    for line in (catalog / "fixture.env").read_text().splitlines():
        key, value = line.split("=", 1)
        if not key.startswith("P15_"):
            raise ValueError("Unexpected fixture variable")
        env[key] = value
    output.mkdir(parents=True, exist_ok=False)
    auth_project = "dp-trino-auth-" + secrets.token_hex(4)
    report = {
        "status": "IN_PROGRESS",
        "project": auth_project,
        "catalog_project": project,
        "started_at": datetime.now(UTC).isoformat(),
        "checks": [],
        "stage": "prepare",
        "source_sha256": {
            relative: hashlib.sha256((root / relative).read_bytes()).hexdigest()
            for relative in [
                "scripts/accept_trino_auth.py",
                "scripts/trino_audit_sink.py",
                "docker/compose.trino-auth.yml",
                "docker/catalog/candidates.json",
            ]
        },
    }
    passwords = {user: secrets.token_hex(24) for user in ["ops", "finance"]}
    tls_password, audit_token = secrets.token_hex(24), secrets.token_hex(24)
    internal_secret = secrets.token_hex(32)
    private_values = [
        *passwords.values(),
        tls_password,
        audit_token,
        internal_secret,
        *[v for k, v in env.items() if "PASSWORD" in k or k.endswith("_USER")],
    ]

    def run(*argv, timeout=180, command_env=env):
        result = subprocess.run(
            ["docker", *argv],
            env=command_env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if result.returncode:
            diagnostic = result.stdout + result.stderr
            for value in private_values:
                diagnostic = diagnostic.replace(value, "[REDACTED]")
            write(output / "failure.log", diagnostic)
            raise RuntimeError(
                f"Docker failed at {report['stage']}; see private failure.log"
            )
        return result.stdout.strip()

    source_base = [
        "compose",
        "-f",
        str(root / "docker/compose.catalog.yml"),
        "-p",
        project,
    ]
    auth_base = [
        "compose",
        "-f",
        str(root / "docker/compose.trino-auth.yml"),
        "-p",
        auth_project,
    ]

    def source(*argv):
        return run(*source_base, *argv)

    def auth(*argv):
        return run(*auth_base, *argv)

    if run("ps", "-q", "--filter", f"label=com.docker.compose.project={project}"):
        raise RuntimeError(
            "Source fixture must be stopped; refusing to interrupt another session"
        )
    matrix = json.loads((root / "docker/catalog/candidates.json").read_text())
    for name in ["TRINO", "POSTGRES", "HMS", "MINIO"]:
        actual = run(
            "image", "inspect", env[f"P15_{name}_IMAGE"], "--format", "{{.Id}}"
        )
        if actual != matrix["images"][name]["id"]:
            raise ValueError("Candidate image mismatch")
    env.update(P15_AUTH_DIR=output.as_posix(), P15_BACKEND_NETWORK=project + "_data")
    env["P15_AUDIT_IMAGE"] = run(
        "image", "inspect", "digital-payments-spark:p1.1", "--format", "{{.Id}}"
    )
    report["trino_image"] = matrix["images"]["TRINO"]["id"]
    report["audit_image"] = env["P15_AUDIT_IMAGE"]
    config = output / "trino"
    shutil.copytree(catalog / "trino", config)
    (output / "audit").mkdir()
    write(output / "audit/token", audit_token)
    write(output / "credentials.json", json.dumps(passwords))
    write(
        output / "fixture.env",
        "\n".join(f"{k}={v}" for k, v in env.items() if k.startswith("P15_")),
    )
    # Generate TLS material using the exact Trino image JDK, without host installs.
    key_env = env.copy()
    key_env["P15_KEY_PASSWORD"] = tls_password
    run(
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "none",
        "--user",
        "0",
        "-e",
        "P15_KEY_PASSWORD",
        "-v",
        f"{config}:/certs",
        "--entrypoint",
        "/bin/bash",
        env["P15_TRINO_IMAGE"],
        "-c",
        "keytool -genkeypair -alias server -keyalg RSA -keysize 2048 -validity 7 -dname CN=localhost -ext SAN=IP:127.0.0.1,DNS:localhost,DNS:trino -storetype PKCS12 -keystore /certs/server.p12 -storepass:env P15_KEY_PASSWORD && keytool -exportcert -rfc -alias server -keystore /certs/server.p12 -storepass:env P15_KEY_PASSWORD -file /certs/server.crt",
        command_env=key_env,
    )
    write(
        config / "config.properties",
        (config / "config.properties").read_text()
        + "http-server.authentication.type=PASSWORD\nhttp-server.https.enabled=true\nhttp-server.https.port=8443\n"
        "http-server.https.keystore.path=/etc/trino/server.p12\n"
        + f"http-server.https.keystore.key={tls_password}\ninternal-communication.shared-secret={internal_secret}\n"
        "event-listener.config-files=/etc/trino/http-event-listener.properties\n",
    )
    write(
        config / "node.properties",
        f"node.environment=authfixture\nnode.id={auth_project}\nnode.data-dir=/tmp/trino-data\n",
    )
    write(
        config / "password-authenticator.properties",
        "password-authenticator.name=file\nfile.password-file=/etc/trino/password.db\n",
    )
    entries = []
    for user, password in passwords.items():
        salt = secrets.token_bytes(16)
        digest = hashlib.pbkdf2_hmac("sha1", password.encode(), salt, 600000, dklen=32)
        entries.append(f"{user}:600000:{salt.hex()}:{digest.hex()}")
    write(config / "password.db", "\n".join(entries) + "\n")
    write(
        config / "access-control.properties",
        "access-control.name=file\nsecurity.config-file=/etc/trino/rules.json\n",
    )
    write(config / "rules.json", json.dumps(policy(), indent=2))
    write(
        config / "http-event-listener.properties",
        "event-listener.name=http\nhttp-event-listener.log-completed=true\n"
        "http-event-listener.connect-ingest-uri=http://audit:8081/events\n"
        + f"http-event-listener.connect-http-headers=X-Audit-Token:{audit_token}\n",
    )
    lake = config / "catalog/lake.properties"
    write(
        lake,
        lake.read_text().replace(
            "delta.register-table-procedure.enabled=true",
            "delta.register-table-procedure.enabled=false",
        ),
    )
    query_ids = {}

    def check(name, observed, expected=True):
        report["checks"].append(
            {
                "name": name,
                "pass": observed == expected,
                "observed": observed,
                "expected": expected,
            }
        )
        if observed != expected:
            raise AssertionError(name)

    try:
        report["stage"] = "startup"
        source("up", "-d", "--pull", "never", "postgres", "hms", "minio")
        auth("up", "-d", "--pull", "never")
        port = auth("port", "trino", "8443").rsplit(":", 1)[1]
        client = Client(port, config / "server.crt", passwords)
        for _ in range(90):
            try:
                _, rows = client.sql("SELECT 1")
                if rows == [[1]]:
                    break
            except QueryError as exc:
                if exc.name != "SERVER_STARTING_UP":
                    raise
            except (urllib.error.URLError, OSError, TimeoutError):
                pass
            time.sleep(2)
        else:
            raise RuntimeError("Authenticated Trino did not become ready")
        report["stage"] = "scope-and-denial"
        _, version = client.sql("SELECT version()")
        report["trino_version"] = version[0][0]
        for user, expected in [("ops", [[1, 2**63 - 1]]), ("finance", [[2, 0]])]:
            query_id, rows = client.sql(
                "SELECT id, amount_minor FROM lake.compat.payments ORDER BY id", user
            )
            query_ids[query_id] = (user, user, None)
            check(user + "_exact_scope", rows, expected)
            _, rows = client.sql(
                f"SELECT count(*) FROM lake.compat.payments WHERE id = {2 if user == 'ops' else 1}",
                user,
            )
            check(user + "_cross_scope_empty", rows, [[0]])
            for label, sql in [
                (
                    "write",
                    "INSERT INTO lake.compat.payments VALUES (3, 0, TIMESTAMP '2026-12-03 02:00:00')",
                ),
                ("system_catalog", "SELECT * FROM system.runtime.queries"),
            ]:
                try:
                    client.sql(sql, user)
                except QueryError as exc:
                    check(user + "_" + label + "_denied", exc.name, "PERMISSION_DENIED")
                    query_ids[exc.query_id] = (user, user, "PERMISSION_DENIED")
                else:
                    raise AssertionError("Unauthorized query succeeded")
        for name, kwargs, expected_status in [
            ("missing_password", {"authenticate": False}, 401),
            ("wrong_password", {"password": "deliberately-wrong"}, 401),
            ("unknown_user", {"user": "unknown", "password": "invalid"}, 401),
        ]:
            try:
                client.sql("SELECT 1", **kwargs)
            except urllib.error.HTTPError as exc:
                check(name + "_denied", exc.code, expected_status)
            else:
                raise AssertionError("Authentication bypass succeeded")
        # Identity substitution is rejected by SQL authorization after authentication.
        try:
            client.sql("SELECT 1", asserted_user="finance")
        except QueryError as exc:
            check("impersonation_denied", exc.name, "PERMISSION_DENIED")
            query_ids[exc.query_id] = ("finance", "ops", "PERMISSION_DENIED")
        else:
            raise AssertionError("Impersonation succeeded")
        # The private HTTP listener remains for internal discovery, never for SQL clients.
        probe = "import urllib.request, urllib.error\ntry:\n urllib.request.urlopen(urllib.request.Request('http://trino:8080/v1/statement', data=b'SELECT 1', headers={'X-Trino-User':'ops'}))\nexcept urllib.error.HTTPError as e:\n print(e.code)"
        check(
            "insecure_http_denied",
            auth("exec", "-T", "audit", "python", "-c", probe),
            "403",
        )
        spoof = "import urllib.request, urllib.error\ntry:\n urllib.request.urlopen(urllib.request.Request('http://localhost:8081/events', data=b'{}'))\nexcept urllib.error.HTTPError as e:\n print(e.code)"
        check(
            "unauthenticated_audit_post_denied",
            auth("exec", "-T", "audit", "python", "-c", spoof),
            "401",
        )
        report["stage"] = "audit-correlation"
        events = []
        for _ in range(40):
            path = output / "audit/events.jsonl"
            events = (
                [json.loads(line) for line in path.read_text().splitlines()]
                if path.exists()
                else []
            )
            if set(query_ids).issubset({event["query_id"] for event in events}):
                break
            time.sleep(0.5)
        by_id = {event["query_id"]: event for event in events}
        for query_id, (user, principal, error) in query_ids.items():
            event = by_id.get(query_id, {})
            check(
                "audit_" + query_id,
                (event.get("user"), event.get("principal"), event.get("error")),
                (user, principal, error),
            )
        report["correlated_audit"] = [by_id[key] for key in query_ids]
        report["policy"] = policy()
        check(
            "source_admin_trino_stopped",
            not source("ps", "-q", "--status", "running", "trino"),
        )
        for _ in range(20):
            state = json.loads(run("inspect", auth("ps", "-q", "trino")))[0]["State"]
            if state.get("Health", {}).get("Status") == "healthy":
                break
            time.sleep(1)
        check("trino_healthy", state.get("Health", {}).get("Status"), "healthy")
        report.update(status="PASS", stage="accepted")
        print(
            f"PASS authenticated scopes and audit: {len(report['checks'])} checks",
            flush=True,
        )
    except Exception as exc:
        report.update(
            status="FAIL",
            failure_type=type(exc).__name__,
            failure=str(exc) if isinstance(exc, (AssertionError, QueryError)) else None,
        )
        try:
            diagnostic = auth("logs", "--no-color", "--tail", "180", "trino")
            for value in private_values:
                diagnostic = diagnostic.replace(value, "[REDACTED]")
            write(output / "trino.log", diagnostic)
        except Exception:
            pass
        raise
    finally:
        try:
            auth("stop", "--timeout", "30")
            report["auth_services_stopped"] = True
        finally:
            try:
                source("stop", "--timeout", "30", "postgres", "hms", "minio")
                report["catalog_services_stopped"] = True
            finally:
                if not (
                    report.get("auth_services_stopped")
                    and report.get("catalog_services_stopped")
                ):
                    report.update(status="FAIL", cleanup_failed=True)
                report["finished_at"] = datetime.now(UTC).isoformat()
                write(output / "result.json", json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
