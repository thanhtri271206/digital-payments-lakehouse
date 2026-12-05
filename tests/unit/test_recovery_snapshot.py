"""Recovery comparison must detect changed checkpoint bytes and ignore list order."""

import importlib
import io
from pathlib import Path

import pytest


@pytest.fixture
def snapshot(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "scripts"))
    return importlib.import_module("rehearse_recovery").object_snapshot


class Store:
    def __init__(self, payload, reverse=False):
        self.data = {"offsets/0": payload, "commits/0": b"commit-0"}
        self.reverse = reverse

    def list_buckets(self):
        return {"Buckets": [{"Name": "checkpoints"}]}

    def get_paginator(self, _):
        return self

    def paginate(self, **_):
        items = list(self.data.items())
        if self.reverse:
            items.reverse()
        for key, value in items:
            yield {"Contents": [{"Key": key, "Size": len(value)}]}

    def get_object(self, *, Bucket, Key):
        return {"Body": io.BytesIO(self.data[Key])}


def test_same_count_and_size_but_changed_checkpoint_is_detected(snapshot):
    assert snapshot(Store(b"offset-1")) != snapshot(Store(b"offset-2"))


def test_pagination_and_order_do_not_change_snapshot(snapshot):
    actual = snapshot(Store(b"offset-1", reverse=True))
    assert len(actual) == 2
    assert actual == snapshot(Store(b"offset-1"))
