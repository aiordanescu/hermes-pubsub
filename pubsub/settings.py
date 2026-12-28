"""``platforms.pubsub.extra`` from config.yaml, checked. No Hermes or Google imports.

Nothing here has a default project, topic, subscription, region or model. A key nobody knows is an error, so that a
misspelled limit or endpoint can't be ignored.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

# A Firestore document holds at most 1 MiB, and a character takes up to 4 bytes. Pub/Sub takes 10 MB.
REPLY_CHARS_LIMIT = 250_000
TEXT_CHARS_LIMIT = 1_000_000
# ModifyAckDeadline takes at most 2,500 ids (about 512 KB) in one call.
WAITING_LIMIT = 1_000

_NAME = r"[A-Za-z][A-Za-z0-9._~+%-]{2,254}"
_PROJECT = r"projects/[a-z0-9][a-z0-9.:-]*[a-z0-9]"
_SUBSCRIPTION_RE = re.compile(rf"{_PROJECT}/subscriptions/{_NAME}")
_TOPIC_RE = re.compile(rf"{_PROJECT}/topics/{_NAME}")
_COLLECTION_RE = re.compile(
    rf"{_PROJECT}/databases/(?:\(default\)|[a-z][a-z0-9-]*)/documents/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+)*")
# Check the region name's shape so new locational and regional Pub/Sub endpoints work too.
# https://cloud.google.com/pubsub/docs/reference/service_apis_overview
_REGION = r"[a-z]+(?:-[a-z]+)+[0-9]{1,2}"
# Private Service Connect endpoint names start with a letter and take up to 20 letters and digits.
_ENDPOINT_RE = re.compile(
    rf"(?:pubsub|{_REGION}-pubsub|pubsub\.{_REGION}\.rep|pubsub-[a-z][a-z0-9]{{0,19}}\.p)\.googleapis\.com")
_TARGET_RE = re.compile(r"[a-z][a-z0-9_-]{0,63}")

# Hermes files its own per-platform settings in the same mapping (gateway/config_loader.py, _SHARED_KEYS, and the keys
# that gateway/ reads from a platform's extra). They are Hermes's business and pass.
_HERMES_KEYS = frozenset({
    "allow_admin_from", "allow_from", "allow_silence", "channel_prompts", "cron_continuable_surface",
    "cron_fresh_thread_per_run", "dm_policy", "exclusive_bot_mentions", "free_response_channels",
    "gateway_restart_notification", "group_allow_admin_from", "group_allow_from", "group_policy",
    "group_sessions_per_user", "group_user_allowed_commands", "mention_patterns", "notice_delivery", "reply_in_thread",
    "reply_prefix", "require_mention", "send_read_receipts", "skip_context_files", "thread_sessions_per_user",
    "typing_indicator", "typing_status_text", "unauthorized_dm_behavior", "user_allowed_commands",
    "voice_mention_patterns"})


@dataclass(frozen=True)
class Target:
    """A topic the agent can send to on its own."""

    topic: str
    when: str = ""  # tells the agent what the target is for; without it the agent is not told about the target


@dataclass(frozen=True)
class Settings:
    subscription: str = ""
    reply_topic: str = ""
    reply_collection: str = ""
    reply_ttl_seconds: int = 86_400
    targets: Mapping[str, Target] = field(default_factory=lambda: MappingProxyType({}))
    instructions: str = ""
    strip_markdown: bool = False
    max_concurrency: int = 4
    max_waiting: int = 100
    max_text_chars: int = 32_000
    max_reply_chars: int = 60_000
    endpoint: str = "pubsub.googleapis.com"

    @property
    def name(self) -> str:
        """The subscription's short name: the chat, and the user in PUBSUB_ALLOWED_USERS."""
        return self.subscription.rpartition("/")[2]


_RANGES = {
    "reply_ttl_seconds": (60, 365 * 86_400), "max_concurrency": (1, 50), "max_waiting": (1, WAITING_LIMIT),
    "max_text_chars": (1, TEXT_CHARS_LIMIT), "max_reply_chars": (1, REPLY_CHARS_LIMIT)}
_SHAPES = {
    "subscription": (_SUBSCRIPTION_RE, "projects/<project>/subscriptions/<name>"),
    "reply_topic": (_TOPIC_RE, "projects/<project>/topics/<name>"),
    "reply_collection": (_COLLECTION_RE, "projects/<project>/databases/<database>/documents/<collection>"),
    "endpoint": (_ENDPOINT_RE, "a global, locational, regional or Private Service Connect Pub/Sub host name")}


def _targets(value: Any) -> Mapping[str, Target]:
    if not isinstance(value, Mapping):
        raise ValueError("targets must map names to a topic")
    targets = {}
    for name, entry in value.items():
        if not isinstance(name, str) or not _TARGET_RE.fullmatch(name):
            raise ValueError("a name in targets is not 1-64 characters of a-z 0-9 _ -, starting with a letter")
        if not isinstance(entry, Mapping) or set(entry) - {"topic", "when"}:
            raise ValueError(f"targets.{name} takes only topic and when")
        topic, when = entry.get("topic"), entry.get("when") or ""
        if not isinstance(topic, str) or not _TOPIC_RE.fullmatch(topic):
            raise ValueError(f"targets.{name}.topic must look like projects/<project>/topics/<name>")
        if not isinstance(when, str):
            raise ValueError(f"targets.{name}.when must be text")
        targets[name] = Target(topic, " ".join(when.split()))
    return MappingProxyType(targets)


def read_settings(extra: Mapping[str, Any]) -> Settings:
    """ValueError, fit to be shown, when something is missing or wrong."""
    known = Settings.__dataclass_fields__
    if unknown := sorted(set(extra) - set(known) - _HERMES_KEYS):
        raise ValueError(f"unknown setting: {', '.join(unknown)}")
    values: dict[str, Any] = {}
    for key, value in extra.items():
        if key not in known or value is None or value == "":
            continue
        if key in _SHAPES:
            pattern, shape = _SHAPES[key]
            if not isinstance(value, str) or not pattern.fullmatch(value):
                raise ValueError(f"{key} must look like {shape}" if "<" in shape else f"{key} must be {shape}")
        elif key in _RANGES:
            low, high = _RANGES[key]
            if isinstance(value, bool) or not re.fullmatch(r"\d+", str(value)) or not low <= int(value) <= high:
                raise ValueError(f"{key} must be a whole number from {low} to {high}")
            value = int(value)
        elif key == "strip_markdown":
            if not isinstance(value, bool):
                raise ValueError("strip_markdown must be true or false")
        elif key == "instructions":
            if not isinstance(value, str):
                raise ValueError("instructions must be text")
        elif key == "targets":
            value = _targets(value)
        values[key] = value
    settings = Settings(**values)
    if settings.reply_topic and settings.reply_collection:
        raise ValueError("set reply_topic or reply_collection, not both")
    if settings.name in settings.targets:
        raise ValueError("a target can't have the name of the subscription")
    return settings
