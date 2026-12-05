"""Audit evidence must keep authenticated identity and discard SQL/result payloads."""

import importlib
from pathlib import Path

import pytest


@pytest.fixture
def project_event(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "scripts"))
    return importlib.import_module("trino_audit_sink").project_event


def event():
    return {
        "context": {
            "user": "ops",
            "principal": "ops",
            "remoteClientAddress": "private",
        },
        "metadata": {
            "queryId": "test_query",
            "queryState": "FINISHED",
            "query": "secret sql",
        },
        "output": {"data": "private results"},
    }


def test_only_minimal_identity_is_retained(project_event):
    assert project_event(event()) == {
        "query_id": "test_query",
        "user": "ops",
        "principal": "ops",
        "query_state": "FINISHED",
        "error": None,
    }


def test_denied_query_retains_error_code_only(project_event):
    payload = event()
    payload["failureInfo"] = {
        "errorCode": {"name": "PERMISSION_DENIED"},
        "failureMessage": "private sql",
    }
    assert project_event(payload)["error"] == "PERMISSION_DENIED"
    assert "private sql" not in str(project_event(payload))


@pytest.mark.parametrize("principal", [None, 42, {"name": "ops"}])
def test_unauthenticated_or_invalid_principal_is_rejected(project_event, principal):
    payload = event()
    payload["context"]["principal"] = principal
    with pytest.raises(ValueError, match="identity"):
        project_event(payload)
