import os
import tempfile
from pathlib import Path


class RunStorageNotWritableError(RuntimeError):
    pass


def check_run_storage_writable() -> None:
    dagster_home = os.environ.get("DAGSTER_HOME")
    if not dagster_home:
        return
    storage = Path(dagster_home) / "storage"
    try:
        storage.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=storage, prefix=".write-probe-"):
            pass
    except OSError as error:
        raise RunStorageNotWritableError(
            f"Dagster run storage {storage} is not writable by uid {os.getuid()}: {error}. "
            "Asset outputs and compute logs are written there, so every asset job would fail. "
            f"Fix the owner of the directory or its volume (chown -R {os.getuid()} on the volume), "
            "then restart."
        ) from error
