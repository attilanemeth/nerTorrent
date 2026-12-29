"""Portable configuration for the external migration controller.

No credentials, inventory contents, or host-specific paths are stored here.
"""
import os
from pathlib import Path


def _path(name, default):
    return Path(os.environ.get(name, default))


SCRIPT_DIR = Path(__file__).resolve().parent
BASE = _path("NTD_MIGRATION_DIR", SCRIPT_DIR)
URL = os.environ.get("NTD_MIGRATION_URL", "http://127.0.0.1:9091")
ARCHIVE = _path("NTD_MIGRATION_ARCHIVE", BASE / "torrents.tgz")
PLAN = _path("NTD_MIGRATION_PLAN", BASE / "transmission-awak-plan.json")
EXTRA_PLAN = _path(
    "NTD_MIGRATION_EXTRA_PLAN", BASE / "transmission-extra-import-plan.json"
)
REPORT = _path("NTD_MIGRATION_REPORT", BASE / "transmission-full-migration.json")
COMPAT_MOUNT = os.environ.get("NTD_MIGRATION_COMPAT_MOUNT")
