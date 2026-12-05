"""A zero-exit dbt invocation alone must not certify incomplete/skipped builds."""

import importlib
from pathlib import Path

import pytest


@pytest.fixture
def validate(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "scripts"))
    return importlib.import_module("accept_dbt_writer").validate_dbt_results


def artifact():
    return {
        "results": [
            {"unique_id": "model.fixture.payments", "status": "success"},
            *[
                {"unique_id": f"test.fixture.contract_{number}", "status": "pass"}
                for number in range(5)
            ],
        ]
    }


def test_complete_build_accepted(validate):
    assert len(validate(artifact())) == 6


@pytest.mark.parametrize("status", ["skipped", "error", "fail", "warn"])
def test_nonpassing_test_cannot_certify_build(validate, status):
    payload = artifact()
    payload["results"][-1]["status"] = status
    with pytest.raises(AssertionError):
        validate(payload)


def test_missing_test_rejected(validate):
    payload = artifact()
    payload["results"].pop()
    with pytest.raises(AssertionError):
        validate(payload)


def test_duplicate_test_id_rejected(validate):
    payload = artifact()
    payload["results"][-1] = payload["results"][-2].copy()
    with pytest.raises(AssertionError):
        validate(payload)


@pytest.mark.parametrize("index,status", [(0, "pass"), (1, "success")])
def test_wrong_resource_status_rejected(validate, index, status):
    payload = artifact()
    payload["results"][index]["status"] = status
    with pytest.raises(AssertionError):
        validate(payload)
