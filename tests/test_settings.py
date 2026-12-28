import json

import pytest

from pubsub_parts import cloud, settings

SUBSCRIPTION = "projects/a-project/subscriptions/requests"
TOPIC = "projects/a-project/topics/replies"
COLLECTION = "projects/a-project/databases/(default)/documents/replies"


def read(**extra):
    return settings.read_settings({"subscription": SUBSCRIPTION, **extra})


def test_the_defaults_name_nothing_of_anybodys():
    default = settings.read_settings({})
    assert (default.subscription, default.reply_topic, default.reply_collection, dict(default.targets),
            default.instructions, default.strip_markdown) == ("", "", "", {}, "", False)


def test_everything_set():
    one = read(reply_collection=COLLECTION, reply_ttl_seconds=60, instructions="Be brief.", strip_markdown=True,
               max_concurrency="2", max_waiting=1000, max_text_chars=1_000_000, max_reply_chars=250_000,
               endpoint="us-east1-pubsub.googleapis.com", reply_topic="",
               targets={"door": {"topic": TOPIC, "when": "The door\n is open."}, "quiet": {"topic": TOPIC}})
    assert (one.name, one.max_concurrency, one.targets["door"].when, one.targets["quiet"].when) == (
        "requests", 2, "The door is open.", "")


def test_a_domain_project_and_a_named_database():
    assert read(subscription="projects/example.com:thing/subscriptions/abc").name == "abc"
    read(reply_collection="projects/a-project/databases/other-db/documents/apps/hermes/replies")


@pytest.mark.parametrize("good, bad", [
    ("pubsub.googleapis.com", "storage.googleapis.com"),
    ("us-east1-pubsub.googleapis.com", "storage-pubsub.googleapis.com"),
    ("europe-west12-pubsub.googleapis.com", "us-east1-pubsub.extra.googleapis.com"),
    ("pubsub.us-central1.rep.googleapis.com", "pubsub.storage.rep.googleapis.com"),
    ("pubsub.asia-northeast1.rep.googleapis.com", "pubsub.us-east1.googleapis.com"),
    ("pubsub.antarctica-ice-shelf7.rep.googleapis.com", "pubsub.antarctica-ice-shelf123.rep.googleapis.com"),
    ("pubsub-vpc1.p.googleapis.com", "storage-vpc1.p.googleapis.com"),
    ("pubsub-a.p.googleapis.com", "pubsub-.p.googleapis.com"),
    ("pubsub-abcdefghijklmnopqrst.p.googleapis.com", "pubsub-abcdefghijklmnopqrstu.p.googleapis.com")])
def test_only_pubsub_endpoints(good, bad):
    assert read(endpoint=good).endpoint == good
    with pytest.raises(ValueError, match="endpoint.*Pub/Sub"):
        read(endpoint=bad)


@pytest.mark.parametrize("extra", [
    {"subscription": "requests"}, {"subscription": TOPIC}, {"subscription": 5}, {"subscription": SUBSCRIPTION + "\n"},
    {"reply_topic": SUBSCRIPTION}, {"reply_topic": TOPIC, "reply_collection": COLLECTION},
    {"reply_collection": "replies"}, {"reply_collection": COLLECTION + "/doc"}, {"reply_collection": COLLECTION + "?x=1"},
    {"reply_ttl_seconds": "soon"}, {"reply_ttl_seconds": 59}, {"max_concurrency": 0}, {"max_concurrency": True},
    {"max_concurrency": 1.5}, {"max_waiting": 1001}, {"max_text_chars": -1}, {"max_reply_chars": 250_001},
    {"strip_markdown": "yes"}, {"instructions": ["a"]}, {"targets": ["a"]}, {"targets": {"A b": {"topic": TOPIC}}},
    {"targets": {"door": TOPIC}}, {"targets": {"door": {}}}, {"targets": {"door": {"topic": "x"}}},
    {"targets": {"door": {"topic": TOPIC, "whem": "x"}}}, {"targets": {"door": {"topic": TOPIC, "when": 5}}},
    {"targets": {"requests": {"topic": TOPIC}}}, {"subscriptoin": SUBSCRIPTION}, {"max_concurency": 1},
    {"endpoint": "localhost:8085"}, {"endpoint": "evil.example"}, {"endpoint": "pubsub.googleapis.com.evil.example"},
    {"endpoint": "pubsub.googleapis.com:443"}, {"endpoint": "evil.example/.googleapis.com"},
    {"endpoint": "googleapis.com"}])
def test_bad_settings(extra):
    with pytest.raises(ValueError):
        read(**extra)


def test_the_name_of_an_unknown_setting_is_told():
    with pytest.raises(ValueError, match="reply_topik"):
        read(reply_topik=TOPIC)


KEY = {"type": "service_account", "client_email": "a@b", "private_key": "hunter2", "private_key_id": "1"}


@pytest.mark.parametrize("secret", [
    None, "", "  ", "/path/to/key.json", "{", "[]", "5", json.dumps({**KEY, "type": "external_account"}),
    json.dumps({**KEY, "type": "authorized_user"}), json.dumps({**KEY, "client_email": ""}),
    json.dumps({name: value for name, value in KEY.items() if name != "private_key"}),
    json.dumps({**KEY, "private_key_id": 5}), json.dumps({**KEY, "universe_domain": "evil.example"})])
def test_only_a_whole_service_account_key(secret):
    with pytest.raises(ValueError) as error:
        cloud.read_key(secret)
    assert "PUBSUB_SERVICE_ACCOUNT_JSON" in str(error.value)
    assert "hunter2" not in str(error.value) and "/path" not in str(error.value)


def test_only_what_signing_needs_is_kept():
    key = cloud.read_key(json.dumps({**KEY, "universe_domain": "googleapis.com", "token_uri": "https://evil.example"}))
    assert "evil" not in str(key) and key["private_key"] == "hunter2"
