"""The adapter against Google's own Pub/Sub emulator, so that the fake can't drift away from the real thing.

Runs when EMULATOR_PORT says where the emulator listens. The plugin has no setting for it, so it gets there through the
same proxy as everywhere else.
"""

import asyncio
import json
import os
import time
import uuid

import pytest

from conftest import needs_hermes
from test_adapter import Host, connected, make, until, works  # noqa: F401 (make is a fixture)

PORT = int(os.environ.get("EMULATOR_PORT") or 0)
pytestmark = [needs_hermes, pytest.mark.skipif(not PORT, reason="EMULATOR_PORT is not set")]


class Emulator:
    def __init__(self):
        import grpc
        from google.pubsub_v1.services.publisher.transports.grpc import PublisherGrpcTransport
        from google.pubsub_v1.services.subscriber.transports.grpc import SubscriberGrpcTransport
        channel = grpc.insecure_channel(f"127.0.0.1:{PORT}")
        self.publisher, self.subscriber = PublisherGrpcTransport(channel=channel), SubscriberGrpcTransport(channel=channel)

    def topic(self):
        name = f"projects/test-project/topics/t-{uuid.uuid4().hex}"
        self.publisher.create_topic({"name": name})
        return name

    def subscription(self, topic, **settings):
        from google.pubsub_v1 import types
        name = topic.replace("/topics/", "/subscriptions/") + f"-{uuid.uuid4().hex[:4]}"
        self.subscriber.create_subscription(types.Subscription(name=name, topic=topic, ack_deadline_seconds=10, **settings))
        return name

    def put(self, topic, **fields):
        from google.pubsub_v1 import types
        return self.publisher.publish(types.PublishRequest(
            topic=topic, messages=[types.PubsubMessage(data=json.dumps(fields).encode())])).message_ids[0]

    def pull(self, subscription, timeout=20):
        """The next message, or None."""
        import grpc
        from google.pubsub_v1 import types
        try:
            messages = self.subscriber.pull(types.PullRequest(subscription=subscription, max_messages=1),
                                            timeout=timeout).received_messages
        except grpc.RpcError as exc:
            assert exc.code().name == "DEADLINE_EXCEEDED"
            return None
        for one in messages:
            self.subscriber.acknowledge(types.AcknowledgeRequest(subscription=subscription, ack_ids=[one.ack_id]))
            return one.message
        return None


@pytest.fixture
def emulator(google, monkeypatch):
    from fake_google import Proxy
    from pubsub.cloud import Cloud
    proxy = Proxy(google.authority, {"pubsub": ("h2", PORT)})
    monkeypatch.setenv("https_proxy", proxy.url)
    # The emulator has no permissions to ask about.
    monkeypatch.setattr(Cloud, "granted", lambda self, resource, *permissions: set(permissions))
    yield Emulator()
    assert set(proxy.asked) == {"pubsub.googleapis.com:443"} and google.calls == []


def test_a_round_trip(emulator, make):  # noqa: F811
    async def run():
        requests, replies = emulator.topic(), emulator.topic()
        mine = emulator.subscription(replies)
        adapter = make(emulator.subscription(requests), reply_topic=replies)
        adapter.LEASE_SECONDS = 10  # the shortest there is
        host = Host(brain=works(adapter, "Gr\u00fc\u00dfe \U0001f600"))
        async with connected(adapter, host):
            for _ in range(2):  # the second one is a duplicate
                emulator.put(requests, text="hi", request_id="r-1", conversation_id="c")
            message = await asyncio.to_thread(emulator.pull, mine)
            assert dict(message.attributes) == {"request_id": "r-1", "conversation_id": "c", "origin": "hermes-pubsub"}
            assert json.loads(message.data)["text"] == "Gr\u00fc\u00dfe \U0001f600"
            message_id = emulator.put(requests, txt="a typo")
            message = await asyncio.to_thread(emulator.pull, mine)
            assert message.attributes["request_id"] == message_id
            assert json.loads(message.data)["error"]["code"] == "malformed"
        assert len(host.messages) == 1
        # Everything was acknowledged: nothing comes back after the lease.
        assert await asyncio.to_thread(emulator.pull, adapter._settings.subscription, 15) is None
    asyncio.run(run())


def test_a_waiting_request_is_held_and_given_back_at_the_end(emulator, make):  # noqa: F811
    async def run():
        requests, host = emulator.topic(), Host()
        adapter = make(emulator.subscription(requests))
        adapter.LEASE_SECONDS, adapter.RENEW_SECONDS = 10, 3
        async with connected(adapter, host):
            emulator.put(requests, text="hi", request_id="r-1")
            await until(lambda: host.messages)
            held, = adapter._held.values()
            before = held.ack_id
            await asyncio.sleep(14)
            assert held.ack_id == before  # not delivered again, although its first lease is long over
        began = time.monotonic()
        message = await asyncio.to_thread(emulator.pull, adapter._settings.subscription)
        assert json.loads(message.data)["request_id"] == "r-1" and time.monotonic() - began < 5
    asyncio.run(run())


def test_a_cancel_and_a_large_request(emulator, make):  # noqa: F811
    async def run():
        requests, replies, host = emulator.topic(), emulator.topic(), Host()
        mine = emulator.subscription(replies)
        adapter = make(emulator.subscription(requests), reply_topic=replies, max_text_chars=1_000_000)
        async with connected(adapter, host):
            emulator.put(requests, text="x" * 1_000_000, request_id="r-1")
            await until(lambda: host.messages)
            assert len(host.messages[0].text) == 1_000_000
            emulator.put(requests, cancel="r-1")
            message = await asyncio.to_thread(emulator.pull, mine)
            assert json.loads(message.data)["error"]["code"] == "cancelled"
    asyncio.run(run())


def test_a_deleted_subscription_and_a_quick_goodbye(emulator, make):  # noqa: F811
    from google.pubsub_v1 import types

    async def run():
        adapter, host = make(emulator.subscription(emulator.topic())), Host()
        assert await host.connect(adapter)
        await asyncio.sleep(1)
        began = time.monotonic()
        await adapter.disconnect()
        assert time.monotonic() - began < 1
        emulator.subscriber.delete_subscription(types.DeleteSubscriptionRequest(subscription=adapter._settings.subscription))
        adapter = make(adapter._settings.subscription)
        assert not await host.connect(adapter) and "NOT_FOUND" in host.failures[0][0]
    asyncio.run(run())


def test_the_example_gets_its_own_answer(emulator, make, monkeypatch):  # noqa: F811
    """examples/ask.py, with Google's own client, which the emulator's variable is meant for."""
    import sys
    from conftest import ROOT
    sys.path.insert(0, str(ROOT / "examples"))
    import ask
    from google.auth.credentials import AnonymousCredentials
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", f"127.0.0.1:{PORT}")

    async def run():
        requests, replies = emulator.topic(), emulator.topic()
        adapter = make(emulator.subscription(requests), reply_topic=replies)
        async with connected(adapter, Host(brain=works(adapter, "It is noon."))):
            reply = await asyncio.to_thread(
                ask.ask_through_topic, AnonymousCredentials(), requests, replies,
                {"text": "What time is it?", "request_id": uuid.uuid4().hex}, time.time() + 30)
        assert reply["text"] == "It is noon."
    asyncio.run(run())
