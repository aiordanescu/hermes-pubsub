"""The modules that need neither Hermes nor Google, loaded without the package, whose __init__ needs both."""

import importlib.util
import sys

from conftest import ROOT


def _load(name):
    spec = importlib.util.spec_from_file_location(f"pubsub_parts_{name}", ROOT / "pubsub" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


messages, settings, store, cloud = _load("messages"), _load("settings"), _load("store"), _load("cloud")
