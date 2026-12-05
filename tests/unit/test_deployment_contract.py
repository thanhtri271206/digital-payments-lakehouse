"""Persistent runtime must fail closed and keep bootstrap identity out of workers."""

from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def compose():
    return yaml.safe_load((ROOT / "docker/docker-compose.yml").read_text())


@pytest.mark.parametrize("worker", ["simulator", "spark"])
def test_workers_have_only_their_own_storage_identity(compose, worker):
    environment = compose["services"][worker]["environment"]
    assert not any("ROOT" in key for key in environment)
    assert not any("ROOT" in str(value) for value in environment.values())
    assert f"DP_{worker.upper()}_ACCESS_KEY" in environment["MINIO_ACCESS_KEY"]
    assert f"DP_{worker.upper()}_SECRET_KEY" in environment["MINIO_SECRET_KEY"]
    assert (
        compose["services"][worker]["depends_on"]["minio-init"]["condition"]
        == "service_completed_successfully"
    )


def test_default_runtime_is_internal_and_persistence_is_explicit(compose):
    assert compose["networks"]["data"]["internal"] is True
    assert all(not s.get("ports") for s in compose["services"].values())
    for volume in compose["volumes"].values():
        assert volume["external"] is True
        assert ":?" in volume["name"]
    kafka = compose["services"]["kafka"]
    assert kafka["environment"]["KAFKA_LOG_DIRS"] == "/var/lib/kafka/data"
    assert "kafka-data:/var/lib/kafka/data" in kafka["volumes"]


def test_bootstrap_root_is_explicit_not_a_default_identity(compose):
    bootstrap = compose["services"]["minio-init"]["environment"]
    for field in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD"):
        assert ":?" in bootstrap[field]
    assert not compose["services"]["minio-init"].get("ports")
