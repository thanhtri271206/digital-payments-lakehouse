"""Shared connection configuration: explicit overrides > environment > YAML > defaults."""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


class ConfigurationError(ValueError):
    """Invalid configuration; messages never contain configuration values."""


def load_config(config_path: str | Path = "config/config.yaml") -> dict[str, Any]:
    try:
        with Path(config_path).open(encoding="utf-8") as source:
            config = yaml.safe_load(source)
    except (OSError, UnicodeError, yaml.YAMLError):
        raise ConfigurationError(
            "Cannot read configuration as valid UTF-8 YAML"
        ) from None
    if config is None:
        config = {}
    if not isinstance(config, dict):
        raise ConfigurationError("Configuration must be a mapping")
    for name in ("kafka", "minio", "simulator"):
        if name in config and not isinstance(config[name], dict):
            raise ConfigurationError(f"Configuration section {name} must be a mapping")
    if not isinstance(config.get("simulator", {}).get("rates", {}), dict):
        raise ConfigurationError("simulator.rates must be a mapping")
    return config


@dataclass(frozen=True)
class Connections:
    kafka_bootstrap_servers: str
    kafka_topic_payment_events: str
    minio_endpoint: str
    minio_access_key: str = field(repr=False)
    minio_secret_key: str = field(repr=False)
    minio_ground_truth_bucket: str


# Defaults retain the existing local development contract; scoped identities are
# a separate P1.3 acceptance gate. Never infer service credentials from root env.
FIELDS = {
    "kafka_bootstrap_servers": (
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka",
        "bootstrap_servers",
        "localhost:9092",
    ),
    "kafka_topic_payment_events": (
        "KAFKA_TOPIC_PAYMENT_EVENTS",
        "kafka",
        "topic_payment_events",
        "payment.events.raw",
    ),
    "minio_endpoint": (
        "MINIO_ENDPOINT",
        "minio",
        "endpoint_url",
        "http://localhost:9000",
    ),
    "minio_access_key": ("MINIO_ACCESS_KEY", "minio", "access_key", "admin"),
    "minio_secret_key": ("MINIO_SECRET_KEY", "minio", "secret_key", "password123"),
    "minio_ground_truth_bucket": (
        "MINIO_BUCKET_GROUND_TRUTH",
        "minio",
        "bucket_ground_truth",
        "ground-truth",
    ),
}


def resolve_connections(config=None, *, overrides=None, environ=None) -> Connections:
    config = {} if config is None else config
    overrides = {} if overrides is None else overrides
    environ = os.environ if environ is None else environ
    if not isinstance(config, dict) or not isinstance(overrides, dict):
        raise ConfigurationError(
            "Connection configuration and overrides must be mappings"
        )
    if set(overrides) - FIELDS.keys():
        raise ConfigurationError("Unknown connection override")
    values = {}
    for name, (variable, section, key, default) in FIELDS.items():
        section_config = config.get(section, {})
        if not isinstance(section_config, dict):
            raise ConfigurationError(
                f"Configuration section {section} must be a mapping"
            )
        if overrides.get(name) is not None:
            value = overrides[name]
        elif variable in environ:
            value = environ[variable]
        else:
            value = section_config.get(key, default)
        if not isinstance(value, str) or not value.strip():
            raise ConfigurationError(
                f"Connection setting {name} must be a non-empty string"
            )
        values[name] = value
    return Connections(**values)
