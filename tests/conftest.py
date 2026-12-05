"""Required CI checks must not report success when tests are skipped."""

import pytest


def pytest_addoption(parser):
    parser.addoption(
        "--fail-on-skip",
        action="store_true",
        help="Fail this required check if any test or collection is skipped (incl. xfail)",
    )


class FailOnSkip:
    def __init__(self):
        self.skipped = []

    def pytest_runtest_logreport(self, report):
        if report.skipped:
            self.skipped.append(report.nodeid)

    def pytest_collectreport(self, report):
        if report.skipped:
            self.skipped.append(report.nodeid)

    def pytest_sessionfinish(self, session, exitstatus):
        if self.skipped and exitstatus == pytest.ExitCode.OK:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED

    def pytest_terminal_summary(self, terminalreporter):
        if self.skipped:
            terminalreporter.write_sep(
                "!",
                f"Required check rejected {len(self.skipped)} skipped report(s)",
                red=True,
            )


def pytest_configure(config):
    if config.getoption("--fail-on-skip"):
        config.pluginmanager.register(FailOnSkip(), "fail-on-skip")
