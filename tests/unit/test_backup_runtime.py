"""Backup verifier must reject unsafe archives and detect changed checkpoint bytes."""

import io
import runpy
import tarfile
from pathlib import Path

import pytest

archive_manifest = runpy.run_path(
    str(Path(__file__).resolve().parents[2] / "scripts/backup_runtime.py")
)["archive_manifest"]


def make_archive(path, name="checkpoint/offsets/0", content=b"offset-42", link=None):
    with tarfile.open(path, "w") as archive:
        item = tarfile.TarInfo(name)
        if link:
            item.type = tarfile.SYMTYPE
            item.linkname = link
            archive.addfile(item)
        else:
            item.size = len(content)
            archive.addfile(item, io.BytesIO(content))


def test_checkpoint_bytes_are_compared_not_just_file_count(tmp_path):
    a, b = tmp_path / "a.tar", tmp_path / "b.tar"
    make_archive(a)
    make_archive(b, content=b"offset-43")
    assert archive_manifest(a) != archive_manifest(b)


@pytest.mark.parametrize("name", ["../outside", "/absolute"])
def test_restore_rejects_path_escape(tmp_path, name):
    path = tmp_path / "unsafe.tar"
    make_archive(path, name=name)
    with pytest.raises(ValueError, match="Unsafe archive path"):
        archive_manifest(path)


def test_restore_rejects_external_link(tmp_path):
    path = tmp_path / "unsafe.tar"
    make_archive(path, link="/outside")
    with pytest.raises(ValueError, match="Unsafe archive link"):
        archive_manifest(path)
