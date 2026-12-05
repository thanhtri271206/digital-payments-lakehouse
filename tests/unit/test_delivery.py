"""Deterministic delivery failures must not become successful publication."""

import json

import boto3
import pytest

from simulator.delivery import DeliveryError, publish_events, read_outbox, write_outbox
from simulator.payment_generator import PaymentSimulator

EVENTS = [
    {"transaction_id": "tx-1", "event_id": "event-1"},
    {"transaction_id": "tx-2", "event_id": "event-2"},
]


class Producer:
    def __init__(self, mode="ok"):
        self.mode, self.messages, self.attempts = mode, [], 0

    def produce(self, **kw):
        self.attempts += 1
        if self.mode == "full" or (self.mode == "full-once" and self.attempts == 1):
            raise BufferError("synthetic-private-sentinel")
        if self.mode == "enqueue-fails" and self.attempts == 2:
            raise RuntimeError("synthetic-private-sentinel")
        self.messages.append(kw)

    def poll(self, _):
        pass

    def flush(self, timeout):
        if self.mode == "flush-error":
            raise RuntimeError("synthetic-private-sentinel")
        for index, message in enumerate(self.messages):
            if self.mode == "missing-callback" and index == 1:
                continue
            error = (
                "synthetic-private-sentinel"
                if self.mode == "callback-error" and index == 1
                else None
            )
            message["callback"](error, None)
        return 1 if self.mode == "pending" else 0


@pytest.mark.parametrize(
    "mode",
    [
        "callback-error",
        "missing-callback",
        "pending",
        "flush-error",
        "full",
        "enqueue-fails",
    ],
)
def test_partial_delivery_never_succeeds_or_discloses_client_error(mode):
    producer = Producer(mode)
    with pytest.raises(DeliveryError) as error:
        publish_events(EVENTS, "topic", "broker", producer_factory=lambda _: producer)
    assert "synthetic-private-sentinel" not in str(error.value)
    assert producer.attempts <= 4


def test_queue_retry_is_bounded_and_same_envelope_is_reused():
    producer = Producer("full-once")
    config = {}

    def factory(options):
        config.update(options)
        return producer

    publish_events(EVENTS, "topic", "broker", producer_factory=factory)
    assert producer.attempts == 3
    assert [json.loads(m["value"]) for m in producer.messages] == EVENTS
    assert config["enable.idempotence"] is True
    assert config["message.timeout.ms"] == 10000


def test_invalid_later_event_cannot_publish_a_prefix():
    producer = Producer()
    with pytest.raises(KeyError):
        publish_events(
            [EVENTS[0], {}], "topic", "broker", producer_factory=lambda _: producer
        )
    assert producer.attempts == 0


def test_outbox_retains_exact_ids_and_never_overwrites(tmp_path):
    path = tmp_path / "events.json"
    write_outbox(EVENTS, path)
    assert read_outbox(path) == EVENTS
    with pytest.raises(FileExistsError):
        write_outbox([], path)
    assert read_outbox(path) == EVENTS


@pytest.mark.parametrize(
    "body", ["{}", '[{"event_id":"e"}]', '[{"event_id":"","transaction_id":"t"}]']
)
def test_malformed_replay_rejected(tmp_path, body):
    path = tmp_path / "events.json"
    path.write_text(body)
    with pytest.raises(ValueError):
        read_outbox(path)


def test_required_g0_failure_stops_kafka_and_outbox(tmp_path, monkeypatch):
    class BrokenStore:
        def put_object(self, **_):
            raise OSError("synthetic-private-sentinel")

    monkeypatch.setattr(boto3, "client", lambda *a, **kw: BrokenStore())
    sim = PaymentSimulator()
    published = []
    monkeypatch.setattr(
        sim, "_publish_to_kafka", lambda *a, **kw: published.append(True)
    )
    path = tmp_path / "events.json"
    with pytest.raises(
        RuntimeError, match="Required Ground Truth publication failed"
    ) as error:
        sim.generate_batch(
            n_transactions=1,
            minio_bucket="required",
            kafka_topic="topic",
            event_outbox=path,
        )
    assert "synthetic-private-sentinel" not in str(error.value)
    assert not published and not path.exists()


def test_local_export_failure_also_blocks_publication(tmp_path, monkeypatch):
    target = tmp_path / "not-a-file.json"
    target.mkdir()
    sim = PaymentSimulator()
    published = []
    monkeypatch.setattr(
        sim, "_publish_to_kafka", lambda *a, **kw: published.append(True)
    )
    with pytest.raises(OSError):
        sim.generate_batch(n_transactions=1, export_gt_path=target, kafka_topic="topic")
    assert not published


def test_constructor_failure_is_visible_but_redacted():
    def broken(_):
        raise RuntimeError("synthetic-private-sentinel")

    with pytest.raises(DeliveryError, match="initialization failed") as error:
        publish_events(EVENTS, "topic", "broker", producer_factory=broken)
    assert "synthetic-private-sentinel" not in str(error.value)
    assert error.value.__suppress_context__


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True])
def test_invalid_timeout_fails_before_publication(timeout):
    with pytest.raises(ValueError):
        publish_events(EVENTS, "topic", "broker", timeout_seconds=timeout)
