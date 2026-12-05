"""Connection precedence, CLI forwarding and fail-fast/redacted configuration errors."""

import sys

import pytest

from digital_payments_lakehouse.runtime_config import (
    ConfigurationError,
    load_config,
    resolve_connections,
)
from simulator import payment_generator

CASES = [
    (
        "kafka_bootstrap_servers",
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka",
        "bootstrap_servers",
    ),
    (
        "kafka_topic_payment_events",
        "KAFKA_TOPIC_PAYMENT_EVENTS",
        "kafka",
        "topic_payment_events",
    ),
    ("minio_endpoint", "MINIO_ENDPOINT", "minio", "endpoint_url"),
    ("minio_access_key", "MINIO_ACCESS_KEY", "minio", "access_key"),
    ("minio_secret_key", "MINIO_SECRET_KEY", "minio", "secret_key"),
    (
        "minio_ground_truth_bucket",
        "MINIO_BUCKET_GROUND_TRUTH",
        "minio",
        "bucket_ground_truth",
    ),
]


@pytest.mark.parametrize("field,variable,section,key", CASES)
def test_precedence_and_none_means_unspecified(field, variable, section, key):
    config = {section: {key: "file-value"}}
    assert getattr(resolve_connections(config, environ={}), field) == "file-value"
    env = {variable: "env-value"}
    assert getattr(resolve_connections(config, environ=env), field) == "env-value"
    assert (
        getattr(
            resolve_connections(config, overrides={field: None}, environ=env), field
        )
        == "env-value"
    )
    assert (
        getattr(
            resolve_connections(config, overrides={field: "explicit"}, environ=env),
            field,
        )
        == "explicit"
    )
    assert config == {section: {key: "file-value"}}


@pytest.mark.parametrize("field,variable,section,key", CASES)
def test_empty_env_is_an_error_not_fallback(field, variable, section, key):
    with pytest.raises(ConfigurationError, match=field):
        resolve_connections({section: {key: "valid"}}, environ={variable: ""})
    with pytest.raises(ConfigurationError, match=field):
        resolve_connections(overrides={field: " "}, environ={})


@pytest.mark.parametrize(
    "body",
    [
        "[",
        "[]",
        "false",
        "minio: null",
        "kafka: []",
        "simulator: []",
        "simulator: {rates: 0}",
    ],
)
def test_invalid_config_rejected_by_simulator_and_shared_loader(tmp_path, body):
    path = tmp_path / "invalid.yaml"
    path.write_text(body, encoding="utf-8")
    with pytest.raises(ConfigurationError):
        load_config(path)
    with pytest.raises(ConfigurationError):
        payment_generator.PaymentSimulator(path)


def test_missing_file_does_not_silently_use_defaults(tmp_path):
    with pytest.raises(ConfigurationError):
        load_config(tmp_path / "absent.yaml")


def test_parser_error_and_repr_do_not_disclose_values(tmp_path):
    marker = "synthetic-sensitive-sentinel"
    path = tmp_path / "invalid.yaml"
    path.write_text(f"minio: {{secret_key: {marker}", encoding="utf-8")
    with pytest.raises(ConfigurationError) as error:
        load_config(path)
    assert marker not in str(error.value)
    assert error.value.__suppress_context__
    settings = resolve_connections(
        overrides={"minio_access_key": marker, "minio_secret_key": marker}, environ={}
    )
    assert marker not in repr(settings)


@pytest.mark.parametrize(
    "flags,expected",
    [([], "yaml-topic"), (["--kafka-topic", "cli-topic"], "cli-topic")],
)
def test_simulator_cli_does_not_override_file_topic_by_default(
    tmp_path, monkeypatch, flags, expected
):
    path = tmp_path / "config.yaml"
    path.write_text("kafka: {topic_payment_events: yaml-topic}\n", encoding="utf-8")
    for _, variable, _, _ in CASES:
        monkeypatch.delenv(variable, raising=False)
    observed = {}
    monkeypatch.setattr(
        payment_generator.PaymentSimulator,
        "generate_batch",
        lambda self, **kw: observed.update(kw),
    )
    monkeypatch.setattr(sys, "argv", ["simulator", "--config", str(path), *flags])
    payment_generator.main()
    assert observed["kafka_topic"] == expected


def test_simulator_env_and_cli_share_resolver(tmp_path, monkeypatch):
    path = tmp_path / "config.yaml"
    path.write_text("minio: {endpoint_url: file-endpoint}\n", encoding="utf-8")
    monkeypatch.setenv("MINIO_ENDPOINT", "env-endpoint")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "non-default-access")
    monkeypatch.setenv("MINIO_SECRET_KEY", "non-default-secret")
    assert payment_generator.PaymentSimulator(path).minio_endpoint == "env-endpoint"
    sim = payment_generator.PaymentSimulator(
        path, connection_overrides={"minio_endpoint": "explicit-endpoint"}
    )
    assert sim.minio_endpoint == "explicit-endpoint"
    assert sim.minio_access_key == "non-default-access"


def test_root_environment_is_not_implicitly_a_service_identity():
    result = resolve_connections(
        {"minio": {"access_key": "service-access", "secret_key": "service-secret"}},
        environ={
            "MINIO_ROOT_USER": "root-user",
            "MINIO_ROOT_PASSWORD": "root-password",
        },
    )
    assert result.minio_access_key == "service-access"
    assert result.minio_secret_key == "service-secret"
