"""Shared fixtures. Google is faked on 127.0.0.1 (fake_google.py); no test can reach the real one."""

import atexit
import importlib.util
import json
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(Path(__file__).parent)]

for _name in [name for name in os.environ if name.upper().startswith((
        "GOOGLE_", "GCLOUD_", "CLOUDSDK_", "PUBSUB_", "FIRESTORE_", "HERMES_", "GRPC_")) or name.lower().endswith("_proxy")]:
    del os.environ[_name]
_SCRATCH = Path(tempfile.mkdtemp(prefix="hermes-pubsub-test-"))
atexit.register(shutil.rmtree, _SCRATCH, ignore_errors=True)
# For the tests that import Hermes in this process: never the user's own Hermes home, .netrc or gcloud login.
os.environ["HERMES_HOME"] = str(_SCRATCH / "hermes")
os.environ["HOME"] = str(_SCRATCH / "home")
for _name in ("HERMES_HOME", "HOME"):
    Path(os.environ[_name]).mkdir()

import pytest

HERMES = importlib.util.find_spec("gateway") is not None and importlib.util.find_spec("hermes_cli") is not None
needs_hermes = pytest.mark.skipif(not HERMES, reason="Hermes is not importable; see README, Tests")


@pytest.fixture(scope="session")
def google_server():
    from fake_google import FakeGoogle
    server = FakeGoogle(_SCRATCH)
    os.environ.update(server.environment())
    yield server
    server.close()


@pytest.fixture
def google(google_server):
    google_server.reset()
    yield google_server
    google_server.reset()


@pytest.fixture
def secrets(google):
    """What is in the profile's .env."""
    return {"PUBSUB_SERVICE_ACCOUNT_JSON": json.dumps(google.key)}


def wait_for(check, timeout=30.0, what="condition"):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := check():
            return value
        time.sleep(0.05)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}")
