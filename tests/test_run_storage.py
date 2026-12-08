import importlib
import os
import re
from pathlib import Path

import pytest

from clear_pipeline.run_storage import (
    RunStorageNotWritableError,
    check_run_storage_writable,
)

DOCKERFILE = Path(__file__).resolve().parent.parent / "Dockerfile"


def test_writable_storage_passes_and_leaves_no_file(tmp_path, monkeypatch):
    storage = tmp_path / "storage"
    storage.mkdir()
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))

    check_run_storage_writable()

    assert list(storage.iterdir()) == []


def test_missing_storage_is_created_like_dagster_would(tmp_path, monkeypatch):
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))

    check_run_storage_writable()

    assert (tmp_path / "storage").is_dir()


def test_unset_dagster_home_is_skipped(monkeypatch):
    monkeypatch.delenv("DAGSTER_HOME", raising=False)

    check_run_storage_writable()


@pytest.mark.skipif(os.getuid() == 0, reason="root can write to a read-only directory")
def test_unwritable_storage_raises_naming_path_and_uid(tmp_path, monkeypatch):
    storage = tmp_path / "storage"
    storage.mkdir()
    storage.chmod(0o555)
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))

    try:
        with pytest.raises(RunStorageNotWritableError) as raised:
            check_run_storage_writable()
    finally:
        storage.chmod(0o755)

    message = str(raised.value)
    assert str(storage) in message
    assert f"uid {os.getuid()}" in message


@pytest.mark.skipif(os.getuid() == 0, reason="root can write to a read-only directory")
def test_definitions_refuse_to_import_when_storage_is_unwritable(tmp_path, monkeypatch):
    import clear_pipeline.definitions as definitions

    storage = tmp_path / "storage"
    storage.mkdir()
    storage.chmod(0o555)
    monkeypatch.setenv("DAGSTER_HOME", str(tmp_path))

    try:
        with pytest.raises(RunStorageNotWritableError):
            importlib.reload(definitions)
    finally:
        storage.chmod(0o755)
        monkeypatch.delenv("DAGSTER_HOME")
        importlib.reload(definitions)


def test_dockerfile_keeps_run_storage_writable_by_the_image_user():
    text = DOCKERFILE.read_text()
    instructions = re.sub(r"\\\n\s*", " ", text)

    assert "ENV DAGSTER_HOME=/opt/dagster" in instructions
    assert re.search(r"useradd\b[^\n]*--uid 1000\b[^\n]*\bdagster\b", instructions)
    assert "mkdir -p /opt/dagster/storage" in instructions
    assert "chown -R dagster:dagster /opt/dagster" in instructions

    lines = [line.strip() for line in text.splitlines()]
    assert "USER dagster" in lines
    users = [line for line in lines if line.startswith("USER ")]
    assert users[-1] == "USER dagster"
    assert instructions.index("mkdir -p /opt/dagster/storage") < instructions.index(
        "chown -R dagster:dagster /opt/dagster"
    )
