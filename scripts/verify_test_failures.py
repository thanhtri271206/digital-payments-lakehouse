"""Run real Bronze test with injected setup/assertion/skip failures; require exit 1."""

import argparse
import json
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from tempfile import TemporaryDirectory

PLUGINS = {
    "setup": """
def pytest_fixture_setup(fixturedef, request):
    if fixturedef.argname == 'spark':
        raise RuntimeError('P1.2 injected Spark fixture setup failure')
""",
    "assertion": """
def pytest_runtest_setup(item):
    # Wrong transformation: actual Bronze assertion must reject raw Kafka columns.
    item.module.transform_raw_to_bronze = lambda frame: frame
""",
    "skip": """
import pytest
def pytest_runtest_setup(item):
    pytest.skip('P1.2 injected unexpected skip')
""",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reports", type=Path, required=True)
    args = parser.parse_args()
    reports = args.reports.resolve()
    reports.mkdir(parents=True, exist_ok=True)
    root = Path(__file__).resolve().parents[1]
    target = "tests/integration/test_bronze_ingestion.py::test_transform_raw_to_bronze_schema"
    for mode, plugin in PLUGINS.items():
        with TemporaryDirectory(prefix="p1-2-injection-") as temporary:
            Path(temporary, "failure_plugin.py").write_text(plugin, encoding="utf-8")
            env = os.environ.copy()
            env["PYTHONPATH"] = os.pathsep.join([temporary, env.get("PYTHONPATH", "")])
            report = reports / f"injected-{mode}.xml"
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    target,
                    "--fail-on-skip",
                    "-p",
                    "failure_plugin",
                    "-p",
                    "no:cacheprovider",
                    f"--junitxml={report}",
                    "-q",
                ],
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                timeout=180,
            )
            output = result.stdout + result.stderr
            (reports / f"injected-{mode}.log").write_text(output, encoding="utf-8")
            suites = ET.parse(report).getroot().findall("testsuite")
            counts = {
                name: sum(int(suite.get(name, 0)) for suite in suites)
                for name in ("tests", "errors", "failures", "skipped")
            }
            expected = {"setup": "errors", "assertion": "failures", "skip": "skipped"}
            if (
                result.returncode != 1
                or counts[expected[mode]] != 1
                or counts["tests"] != 1
            ):
                raise RuntimeError(
                    f"{mode}: expected exit 1 and one {expected[mode]}; "
                    f"got exit {result.returncode}, {counts}\n{output}"
                )
            # Verify failure cause, not merely a broken environment with the same exit.
            needle = {
                "setup": "P1.2 injected Spark fixture setup failure",
                "assertion": "AssertionError",
                "skip": "Required check rejected 1 skipped report(s)",
            }[mode]
            if needle not in output:
                raise RuntimeError(f"{mode}: expected cause absent\n{output}")
            print(json.dumps({"mode": mode, "exit": result.returncode, **counts}))


if __name__ == "__main__":
    main()
