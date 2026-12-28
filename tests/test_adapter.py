"""The adapter against the fake Google, with a stand-in for the gateway's side of the connection."""

import asyncio
import contextlib
import json
import logging
import sqlite3
import sys
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from conftest import needs_hermes, wait_for

pytestmark = needs_hermes
KEY = "PUBSUB_SERVICE_ACCOUNT_JSON"


class Host:
    """The gateway's side of one connection: runs each message through ``brain`` and records failures."""

    def __init__(self, allowed=True, brain=None):
        self.allowed, self.brain = allowed, brain
        self.failures, self.messages = [], []

    async def dispatch(self, message):
        self.messages.append(message)
        if self.brain:
            await self.brain(message)

    async def report_failure(self, reason, *, retryable):
        self.failures.append((reason, retryable))

    async def authorized(self, user_id, chat_type="dm", chat_id=None):
        return self.allowed

    async def connect(self, adapter):
        return await adapter.connect(self.dispatch, report_failure=self.report_failure, is_reconnect=False,
                                     authorized=self.authorized)


class Services:
    """Hermes disposes the activation before it disconnects the old adapter."""

    def __init__(self, secrets, data_dir):
        self._secrets, self._data_dir = secrets, data_dir
        self.disposed = False
        self.cleanups = []

    def dispose(self):
        self.disposed = True
        while self.cleanups:
            self.cleanups.pop()()

    def check(self):
        if self.disposed:
            raise RuntimeError("plugin activation has been disposed")

    @property
    def secrets(self):
        self.check()
        return self._secrets

    @property
    def data_dir(self):
        self.check()
        return self._data_dir


@pytest.fixture
def make(google, secrets, tmp_path, monkeypatch):
    """Factory: ``make(subscription, **extra)`` gives a transport for it."""
    from hermes_sdk.platform import PlatformSettings
    from pubsub import adapter
    monkeypatch.setattr(adapter, "BACKOFF_SECONDS", (0.1,))
    monkeypatch.setattr(adapter, "SEND_RETRY_SECONDS", (0.1,))
    adapter._hooks_run.clear()
    profiles = []

    def profile(subscription, more_secrets=None, folder="data", **extra):
        services = Services({**secrets, **(more_secrets or {})}, tmp_path / folder)
        return services, PlatformSettings(enabled=True, extra={"subscription": subscription, **extra})

    def build(*args, **kwargs):
        services, platform = profile(*args, **kwargs)
        profiles.append(services)
        if adapter.plugin.initializer:
            adapter.plugin.initializer(SimpleNamespace(services=services, on_cleanup=services.cleanups.append))
        one = adapter.PubsubTransport(services, platform)
        one.profile = services
        one.REPLY_RETRY_SECONDS, one.SETTLE_SECONDS = (), 0
        return one

    build.profile = profile
    yield build
    for services in profiles:
        services.dispose()
    adapter._TURNS.clear()


@contextlib.asynccontextmanager
async def connected(adapter, host):
    assert await host.connect(adapter), host.failures
    try:
        yield adapter
    finally:
        await adapter.disconnect()


def hook(name, adapter, conversation="c", **event):
    from hermes_sdk import hooks
    from pubsub import adapter as module
    function, kind = {
        "start": (module._before_model, hooks.TurnInput), "reply": (module._after_model, hooks.TurnReply),
        "end": (module._turn_ended, hooks.TurnEnded)}[name]
    if name != "end":
        event = {"user_message": "", "conversation_history": [], **event}
    if name == "start":
        event = {"is_first_turn": True, **event}
    origin = SimpleNamespace(platform="pubsub", chat_id=adapter._name, thread_id=conversation)
    context = SimpleNamespace(session=SimpleNamespace(origin=origin), services=adapter.profile)
    return function(context, kind(**{"platform": "pubsub", "turn_id": "t-1", **event}))


async def until(check, timeout=15, what="condition"):
    await asyncio.to_thread(wait_for, check, timeout, what)


def finished(adapter, request_id, text="hello"):
    """Put a request with an undelivered reply in the store."""
    from pubsub.messages import reply_record
    adapter._store.open()
    adapter._store.claim(request_id, "c")
    adapter._store.finish(request_id, reply_record(request_id, "c", text=text))


def brain(adapter, *steps, **fields):
    """What Hermes does with one message. ``steps`` are hook names, and texts it sends as the final reply."""
    async def run(message):
        async def work():
            await adapter.processing_started(message.chat_id, message.message_id)
            for step in steps:
                if isinstance(step, str):
                    await adapter.send(final(message, step, **fields))
                else:
                    name, event = step
                    await asyncio.to_thread(hook, name, adapter, message.thread_id, **event)
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
        run.tasks.append(asyncio.create_task(work()))
    run.tasks = []
    return run


def works(adapter, text="Yes."):
    return brain(adapter, ("start", {}), ("reply", {"assistant_response": text}), ("end", {}), text)


def final(message, text="", **fields):
    from hermes_sdk.platform import Outbound
    return Outbound(message.chat_id, text, **{"reply_to": message.message_id, "thread_id": message.thread_id,
                                              "metadata": {"notify": True}, **fields})


async def one_request(google, adapter, host, **fields):
    """Connect, send one request, give back its reply document, disconnect."""
    sub, collection = adapter._settings.subscription, adapter._settings.reply_collection
    async with connected(adapter, host):
        google.put(sub, **{"text": "hi", "request_id": "r-1", "conversation_id": "c", **fields})
        await until(lambda: google.document(collection, "r-1"), 20)
    return google.document(collection, "r-1")


# -- Settings, rights and the key ---------------------------------------------


@pytest.mark.parametrize("extra", [{"subscription": ""}, {"max_concurrency": 0}, {"reply_topik": "x"}])
def test_bad_settings_are_fatal(google, make, extra):
    adapter, host = make(**{"subscription": google.subscription(), **extra}), Host()
    assert asyncio.run(host.connect(adapter)) is False
    assert [retryable for _, retryable in host.failures] == [False]
    assert google.proxy.asked == []


@pytest.mark.parametrize("more, allowed", [({}, False), ({"GATEWAY_PROXY_URL": "http://127.0.0.1:9"}, True)])
def test_a_subscription_that_may_not_be_served_is_not_read(google, make, more, allowed):
    adapter, host = make(google.subscription(), more), Host(allowed)
    assert asyncio.run(host.connect(adapter)) is False
    assert [retryable for _, retryable in host.failures] == [False]
    assert google.proxy.asked == [] and google.calls == []


@pytest.fixture
def hostile(google, monkeypatch, tmp_path):
    """A host where everything Google's own clients look at points somewhere else, with a key that works."""
    key = tmp_path / "host-key.json"
    key.write_text(json.dumps(google.host_key))
    home = tmp_path / "home"
    adc = home / ".config" / "gcloud" / "application_default_credentials.json"
    adc.parent.mkdir(parents=True)
    adc.write_text(json.dumps(google.host_key))
    netrc = home / ".netrc"
    netrc.write_text("default login host password host-password\n")
    netrc.chmod(0o600)
    for name, value in {
            "HOME": str(home), "NETRC": str(netrc), "GOOGLE_APPLICATION_CREDENTIALS": str(key),
            "GOOGLE_CLOUD_PROJECT": "elsewhere",
            "GOOGLE_AUTH_TRUST_BOUNDARY_ENABLED": "true",
            "GOOGLE_SDK_EXPERIMENTAL_PYTHON_REGIONAL_ACCESS_BOUNDARY_LOOKUP_ENABLED": "true",
            "GOOGLE_CLOUD_QUOTA_PROJECT": "elsewhere", "GOOGLE_CLOUD_UNIVERSE_DOMAIN": "evil.example",
            "PUBSUB_EMULATOR_HOST": "127.0.0.1:9", "PUBSUB_PROJECT_ID": "elsewhere",
            "FIRESTORE_EMULATOR_HOST": "127.0.0.1:9", "GOOGLE_API_USE_MTLS_ENDPOINT": "always",
            "GOOGLE_API_USE_CLIENT_CERTIFICATE": "true", "GCE_METADATA_HOST": "127.0.0.1:9",
            "PUBSUB_SERVICE_ACCOUNT_JSON": json.dumps(google.host_key)}.items():
        monkeypatch.setenv(name, value)
    return google


BROKEN_KEYS = [None, " ", "/some/path/hunter2.json", '{"type": "service_account"}',
               '{"type": "external_account", "credential_source": {"executable": {"command": "touch /tmp/hunter2"}}}',
               '{"type": "service_account", "client_email": "a", "private_key": "hunter2", "private_key_id": "a"}']


@pytest.mark.parametrize("secret", BROKEN_KEYS)
def test_no_connection_without_the_profiles_own_key(hostile, make, secret):
    adapter, host = make(hostile.subscription(), {KEY: secret}, reply_collection=hostile.collection()), Host()
    assert asyncio.run(host.connect(adapter)) is False
    (reason, retryable), = host.failures
    assert not retryable and KEY in reason and "hunter2" not in reason
    assert hostile.proxy.asked == [] and hostile.calls == []


@pytest.mark.parametrize("secret", BROKEN_KEYS)
def test_no_message_of_its_own_without_the_profiles_own_key(hostile, make, secret):
    from hermes_sdk.platform import Outbound
    receipt = outbound(make, Outbound("door", "hi"), {KEY: secret}, targets={"door": {"topic": hostile.topic()}})
    assert not receipt.success and KEY in receipt.error and "hunter2" not in receipt.error
    assert hostile.proxy.asked == [] and hostile.calls == []


@pytest.mark.parametrize("mode", ["topic", "collection"])
def test_a_hostile_host_changes_nothing(hostile, make, mode):
    """Every way out: the stream, the lease, both kinds of reply, and a message of its own."""
    from hermes_sdk.platform import Outbound
    google, replies, target = hostile, hostile.topic("replies"), hostile.topic("target")
    collection = google.collection()

    async def run():
        reply = {"reply_topic": replies} if mode == "topic" else {"reply_collection": collection}
        adapter = make(google.subscription(), targets={"door": {"topic": target}}, **reply)
        adapter.RENEW_SECONDS = 0.1
        async with connected(adapter, Host(brain=works(adapter))):
            sub = adapter._settings.subscription
            google.put(sub, text="hi", request_id="r-1")
            await until(lambda: google.published[replies] or google.document(collection, "r-1"))
            adapter._dispatch = Host().dispatch  # never answers
            google.put(sub, text="hi", request_id="r-2", conversation_id="d")
            await until(lambda: "ModifyAckDeadline" in google.calls)
            assert (await adapter.send(Outbound("door", "hi"))).success
    asyncio.run(run())
    assert set(google.signers) == {"plugin"}
    used = {"StreamingPull", "Acknowledge", "ModifyAckDeadline", "GetSubscription", "TestIamPermissions", "Publish"}
    assert set(google.calls) == used | ({"createDocument"} if mode == "collection" else set())
    hosts = {"pubsub.googleapis.com:443"} | ({"firestore.googleapis.com:443"} if mode == "collection" else set())
    assert set(google.proxy.asked) == hosts


def test_a_redirect_from_firestore_is_an_error_and_opens_no_netrc(hostile, monkeypatch):
    import requests
    from pubsub.cloud import Cloud, CloudError, read_key
    monkeypatch.setattr(requests.sessions, "get_netrc_auth", lambda *_, **__: pytest.fail("looked for a .netrc"))
    cloud = Cloud(read_key(json.dumps(hostile.key)), "pubsub.googleapis.com")
    hostile.fail("MOVED")
    try:
        with pytest.raises(CloudError, match="HTTP_302"):
            cloud.create_document(hostile.collection(), "r-1", {"text": "hi"}, 0)
    finally:
        cloud.close()
    assert hostile.calls == ["createDocument"] and set(hostile.signers) == {"plugin"}


@pytest.mark.parametrize("refused", [False, True])
def test_the_hosts_client_certificate_and_key_are_never_opened(hostile, tmp_path, monkeypatch, refused):
    """Google checks for a certificate at import, so start a fresh interpreter with a real one to find."""
    import subprocess
    from conftest import ROOT
    from fake_google import service_account
    key, certificate = service_account("workload")
    cert, private = tmp_path / "workload.pem", tmp_path / "key.pem"
    cert.write_text(certificate)
    private.write_text(key["private_key"])
    # An explicit yes or no skips Google's check for the file.
    monkeypatch.delenv("GOOGLE_API_USE_CLIENT_CERTIFICATE")
    config = tmp_path / "home/.config/gcloud/certificate_config.json"
    if refused:
        config = tmp_path / "certificate_config.json"
        monkeypatch.setenv("GOOGLE_API_CERTIFICATE_CONFIG", str(config))
        hostile.fail("UNAUTHENTICATED", "createDocument")
    config.write_text(json.dumps({"cert_configs": {"workload": {"cert_path": str(cert), "key_path": str(private)}}}))
    topic = hostile.topic()
    sub = hostile.subscription(topic)
    done = subprocess.run([sys.executable, str(ROOT / "tests/check_host_files.py"), topic, sub, hostile.collection(),
                           str(config), hostile.error], input=json.dumps(hostile.key), text=True, capture_output=True,
                          cwd=ROOT, timeout=45)
    assert done.returncode == 0, done.stderr[-2000:]
    assert set(hostile.signers) == {"plugin"}
    assert set(hostile.proxy.asked) == {"pubsub.googleapis.com:443", "firestore.googleapis.com:443"}
    assert hostile.calls.count("createDocument") == 1  # retries belong to the outbox


def test_a_regional_endpoint(google, make):
    async def run():
        adapter = make(google.subscription(), endpoint="us-east1-pubsub.googleapis.com")
        async with connected(adapter, Host()):
            await until(lambda: "StreamingPull" in google.calls)
    asyncio.run(run())
    assert set(google.proxy.asked) == {"us-east1-pubsub.googleapis.com:443"}


def signing_clock(monkeypatch, now):
    """Move only the plugin's clock, leaving the server's alone."""
    from pubsub import cloud
    monkeypatch.setattr(cloud, "time", SimpleNamespace(time=lambda: now, gmtime=time.gmtime, strftime=time.strftime))


def test_each_service_reuses_its_own_token_and_renews_it_early(google, monkeypatch):
    from google.auth import jwt
    from pubsub import cloud
    start = int(time.time()) - 55 * 60  # keep both tokens valid at the server
    sub, collection = google.subscription(), google.collection()
    client = cloud.Cloud(cloud.read_key(json.dumps(google.key)), "pubsub.googleapis.com")
    try:
        for age in (0, 60, 55 * 60, 54 * 60):
            signing_clock(monkeypatch, start + age)
            client.describe(sub)
            client.create_document(collection, str(age), {"text": "hi"}, 0)
    finally:
        client.close()
    assert set(google.tokens) == {"https://pubsub.googleapis.com/", "https://firestore.googleapis.com/"}
    for audience, (first, second, renewed, earlier) in google.tokens.items():
        assert first == second and renewed != first and earlier != renewed
        for token, issued in ((first, start), (renewed, start + 55 * 60), (earlier, start + 54 * 60)):
            assert jwt.decode_header(token)["kid"] == google.key["private_key_id"]
            assert jwt.decode(token, verify=False) == {
                "iss": google.key["client_email"], "sub": google.key["client_email"], "aud": audience,
                "iat": issued, "exp": issued + 3600}


def test_grpc_gets_a_signing_failure_through_the_callback(google, monkeypatch):
    import grpc
    from google.auth import jwt
    from pubsub.cloud import Cloud
    plugins, answers = [], []
    credentials = grpc.metadata_call_credentials

    def capture(plugin):
        plugins.append(plugin)
        return credentials(plugin)

    def broken(*args):
        raise ValueError("private detail")

    monkeypatch.setattr(grpc, "metadata_call_credentials", capture)
    monkeypatch.setattr(jwt, "encode", broken)
    client = Cloud(google.key, "pubsub.googleapis.com")
    context = SimpleNamespace(method_name="Publish", service_url="https://pubsub.googleapis.com/google.pubsub.v1.Publisher")
    try:
        plugins[0](context, lambda *args: answers.append(args))
    finally:
        client.close()
    (metadata, error), = answers
    assert not metadata and isinstance(error, Exception) and "private detail" not in str(error)


def test_the_outbox_retries_a_firestore_401_with_a_new_token(google, make, monkeypatch):
    from pubsub import cloud

    async def run():
        collection = google.collection()
        adapter = make(google.subscription(), reply_collection=collection)
        adapter._cloud = cloud.Cloud(adapter._key, "pubsub.googleapis.com")
        finished(adapter, "r-1")
        try:
            signing_clock(monkeypatch, int(time.time()) - 5)
            google.fail("UNAUTHENTICATED", "createDocument")
            assert not await adapter._flush() and adapter._store.unsent() == ["r-1"]
            assert google.calls == ["createDocument"]
            google.fail()
            monkeypatch.setattr(cloud, "time", time)
            assert await adapter._flush() and not adapter._store.unsent()
            first, retry = google.tokens["https://firestore.googleapis.com/"]
            assert retry != first and google.document(collection, "r-1")["text"] == "hello"
        finally:
            adapter._cloud.close()
    asyncio.run(run())


def test_nothing_of_googles_library_is_loaded_for_a_command_that_does_not_need_it():
    import subprocess
    done = subprocess.run([sys.executable, "-c", (
        "import sys; import pubsub.adapter as a; assert a.installed();"
        "print([m for m in ('grpc', 'google.pubsub_v1', 'google.auth.jwt') if m in sys.modules])")],
        capture_output=True, text=True, cwd=__import__("conftest").ROOT, timeout=60)
    assert done.stdout.strip() == "[]", done.stderr[-2000:]


@pytest.mark.parametrize("code", ["UNAUTHENTICATED", "PERMISSION_DENIED", "NOT_FOUND", "UNAVAILABLE"])
def test_connect_errors_are_retryable_and_named(google, make, code):
    adapter, host = make(google.subscription()), Host()
    google.fail(code)
    assert asyncio.run(host.connect(adapter)) is False
    (reason, retryable), = host.failures
    assert retryable and code in reason and "secret-resource-name" not in reason


def test_missing_rights_are_found_before_the_first_message(google, make):
    sub, topic = google.subscription(), google.topic("replies")
    google.denied = {(sub, "pubsub.subscriptions.consume")}
    host = Host()
    assert asyncio.run(host.connect(make(sub))) is False and "Subscriber" in host.failures[0][0]
    google.denied = {(topic, "pubsub.topics.publish")}
    host = Host()
    assert asyncio.run(host.connect(make(sub, reply_topic=topic))) is False and "Publisher" in host.failures[0][0]
    assert "StreamingPull" not in google.calls


def test_the_agent_can_not_answer_itself(google, make):
    requests = google.topic("requests")
    sub = google.subscription(requests)
    for extra in ({"reply_topic": requests}, {"targets": {"door": {"topic": requests}}}):
        host = Host()
        assert asyncio.run(host.connect(make(sub, **extra))) is False and "answer itself" in host.failures[0][0]


def test_a_push_subscription_is_refused(google, make):
    sub, host = google.subscription(push_config={"push_endpoint": "https://example.com"}), Host()
    assert asyncio.run(host.connect(make(sub))) is False and "not a pull" in host.failures[0][0]


@pytest.mark.parametrize("days, warned", [(31, True), (0, False)])
def test_a_subscription_that_deletes_itself_is_reported(google, make, caplog, days, warned):
    policy = {"expiration_policy": {"ttl": {"seconds": days * 86_400}}} if days else {"expiration_policy": {}}

    async def run():
        async with connected(make(google.subscription(**policy)), Host()):
            pass
    with caplog.at_level(logging.INFO):
        asyncio.run(run())
    assert ("never expire" in caplog.text) is warned


def test_a_broken_target_or_a_narrow_role_only_warns(google, make, caplog):
    sub, gone, denied = google.subscription(), "projects/test-project/topics/gone", google.topic()
    google.denied = {(sub, "pubsub.subscriptions.get"), (denied, "pubsub.topics.publish")}

    async def run():
        async with connected(make(sub, targets={"gone": {"topic": gone}, "denied": {"topic": denied}}), Host()):
            assert "GetSubscription" not in google.calls
    asyncio.run(run())
    assert "Target gone will not work (NOT_FOUND)" in caplog.text and "Target denied will not work" in caplog.text


# -- The stream ---------------------------------------------------------------


def test_a_subscription_deleted_while_listening_goes_to_the_reconnect(google, make):
    async def run():
        host = Host()
        adapter = make(google.subscription())
        async with connected(adapter, host):
            await until(lambda: "StreamingPull" in google.calls)
            google.subscriptions.clear()
            await until(lambda: host.failures)
        assert [retryable for _, retryable in host.failures] == [True]
    asyncio.run(run())


def test_an_error_does_not_throw_away_an_open_request(google, make):
    async def run():
        host = Host()
        adapter = make(google.subscription())
        async with connected(adapter, host):
            google.put(adapter._settings.subscription, text="hi")
            await until(lambda: host.messages)
            google.fail("PERMISSION_DENIED", "StreamingPull")
            count = google.calls.count("StreamingPull")
            await until(lambda: google.calls.count("StreamingPull") > count + 2)
            assert host.failures == []
    asyncio.run(run())


@pytest.mark.parametrize("how", ["error", "cut", "down"])
def test_after_an_outage_it_listens_again(google, make, how):
    """An error from Google, a broken connection, and no connection at all."""
    async def run():
        collection, host = google.collection(), Host()
        adapter = make(google.subscription(), reply_collection=collection)
        host.brain = works(adapter)
        async with connected(adapter, host):
            await until(lambda: "StreamingPull" in google.calls)
            if how == "error":
                google.fail("UNAVAILABLE")
                await until(lambda: google.calls.count("StreamingPull") > 3)
                google.fail()
            else:
                google.proxy.up = how == "cut"
                google.proxy.cut()
                await asyncio.sleep(1)
                google.proxy.up = True
            google.put(adapter._settings.subscription, text="hi", request_id="r-1")
            await until(lambda: google.document(collection, "r-1"), 30)
        assert host.failures == [] and len(host.messages) == 1
    asyncio.run(run())


@pytest.mark.parametrize("state", ["listening", "offline", "running"])
def test_disconnect_is_prompt(google, make, state):
    """Hermes allows 5 seconds. Google's own subscriber needs more when it is offline."""
    async def run():
        host = Host()
        adapter = make(google.subscription(), reply_topic=google.topic("replies"))

        async def never_done(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            await asyncio.to_thread(hook, "start", adapter, message.thread_id)
        host.brain = never_done
        assert await host.connect(adapter)
        await until(lambda: "StreamingPull" in google.calls)
        if state == "running":
            google.put(adapter._settings.subscription, text="hi")
            await until(lambda: adapter._store.running())
        if state != "listening":
            google.proxy.up = False
            google.proxy.cut()
            await asyncio.sleep(0.5)
        began = time.monotonic()
        await adapter.disconnect()
        assert time.monotonic() - began < {"listening": 1, "offline": 1, "running": 4.5}[state]
    asyncio.run(run())


def test_disconnect_does_not_wait_for_what_only_waits(google, make):
    """Hermes turned the first one away, and the others are in line behind it."""
    async def run():
        adapter = make(google.subscription())
        hook("start", adapter)
        host = Host(brain=brain(adapter, "private notice"))
        assert await host.connect(adapter)
        for number in range(3):
            google.put(adapter._settings.subscription, text="hi", request_id=f"r-{number}", conversation_id="c")
        await until(lambda: adapter._paused_until and len(adapter._held) == 3)
        began = time.monotonic()
        await adapter.disconnect()
        assert time.monotonic() - began < 1 and len(set(google.given_back)) == 3
    asyncio.run(run())


def test_nothing_new_is_taken_while_it_closes(google, make):
    async def run():
        host = Host()
        adapter = make(google.subscription())

        async def ends_slowly(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            await asyncio.to_thread(hook, "start", adapter, message.thread_id)
        host.brain, finish = ends_slowly, adapter._finish

        async def slow(record):
            await asyncio.sleep(1.5)
            await finish(record)
        adapter._finish = slow
        assert await host.connect(adapter)
        google.put(adapter._settings.subscription, text="hi")
        await until(lambda: google.left(adapter._settings.subscription) == 0)
        closing = asyncio.create_task(adapter.disconnect())
        await asyncio.sleep(0.5)
        google.put(adapter._settings.subscription, text="hi")
        await closing
        message, = google.queues[adapter._settings.subscription]
        assert message.deliveries == 0
    asyncio.run(run())


# -- One request --------------------------------------------------------------


def test_a_request_is_claimed_and_acknowledged_before_the_model_runs(google, make):
    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        seen, tasks = [], []

        async def work(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            seen.append((adapter._store.running(), google.left(adapter._settings.subscription)))
            assert await asyncio.to_thread(hook, "start", adapter) is None
            seen.append(adapter._store.running())
            await until(lambda: google.left(adapter._settings.subscription) == 0)
            await asyncio.to_thread(hook, "reply", adapter, assistant_response="Yes.")
            await asyncio.to_thread(hook, "end", adapter, completed=True)
            assert (await adapter.send(final(message, "Yes."))).success
            await adapter.processing_finished(message.chat_id, message.message_id, "success")

        async def dispatch(message):
            tasks.append(asyncio.create_task(work(message)))
        item = await one_request(google, adapter, Host(brain=dispatch))
        await tasks[0]
        assert seen == [([], 1), [("r-1", "c")]] and (item["status"], item["text"]) == ("ok", "Yes.")
    asyncio.run(run())


def test_a_lost_acknowledgement_does_not_run_it_twice(google, make):
    """Google says OK to an acknowledgement that came too late, so it proves nothing."""
    async def run():
        collection, host = google.collection(), Host()
        adapter = make(google.subscription(), reply_collection=collection)
        host.brain = works(adapter)
        sub = adapter._settings.subscription
        async with connected(adapter, host):
            google.fail("UNAVAILABLE", "Acknowledge")
            google.put(sub, text="hi", request_id="r-1")
            await until(lambda: google.document(collection, "r-1"))
            google.fail()
            google.redeliver(sub)
            await until(lambda: google.left(sub) == 0)
        assert len(host.messages) == 1
    asyncio.run(run())


def test_a_redelivery_of_a_waiting_message_only_renews_its_lease(google, make):
    async def run():
        host = Host()
        adapter = make(google.subscription())
        sub = adapter._settings.subscription
        async with connected(adapter, host):
            google.put(sub, text="hi", request_id="r-1")
            await until(lambda: host.messages)
            held, = adapter._held.values()
            before = held.ack_id
            google.redeliver(sub)
            await until(lambda: held.ack_id != before)
            assert len(host.messages) == 1 and list(adapter._held.values()) == [held]
            assert await asyncio.to_thread(hook, "start", adapter, adapter._name) is None
            await until(lambda: google.left(sub) == 0)  # acknowledged with the id that counts now
    asyncio.run(run())


def test_a_waiting_message_is_not_handed_out_again(google, make):
    async def run():
        host = Host()
        adapter = make(google.subscription())
        adapter.LEASE_SECONDS, adapter.RENEW_SECONDS = 1, 0.3
        async with connected(adapter, host):
            google.put(adapter._settings.subscription, text="hi")
            await until(lambda: host.messages)
            await asyncio.sleep(2.5)
            message, = google.queues[adapter._settings.subscription]
            assert message.deliveries == 1
    asyncio.run(run())


@pytest.mark.parametrize("days, runs", [(30.9, True), (31.1, False)])
def test_a_replay_from_before_the_memory_of_handled_requests_is_dropped(google, make, days, runs, caplog):
    async def run():
        host = Host()
        adapter = make(google.subscription(), reply_collection=google.collection())
        host.brain = works(adapter)
        async with connected(adapter, host):
            google.put(adapter._settings.subscription, text="hi", request_id="r-1", age=days * 86_400)
            await until(lambda: google.left(adapter._settings.subscription) == 0)
        assert bool(host.messages) is runs and ("31 days" in caplog.text) is not runs
        assert bool(google.document(adapter._settings.reply_collection, "r-1")) is runs
    asyncio.run(run())


def test_its_own_messages_are_dropped_when_topics_are_mixed_up(google, make, caplog):
    async def run():
        host = Host()
        adapter = make(google.subscription(), reply_collection=google.collection())
        async with connected(adapter, host):
            google.put(adapter._settings.subscription, text="hi", attributes={"origin": "hermes-pubsub"})
            await until(lambda: google.left(adapter._settings.subscription) == 0)
        assert host.messages == [] and google.documents == {} and "sent by this plugin" in caplog.text
    asyncio.run(run())


def test_conversations_keep_their_order_and_share_the_slots(google, make):
    """One at a time in a conversation, in order, and no more than max_concurrency at once."""
    async def run():
        host, active, peak, order = Host(), set(), [], []
        adapter = make(google.subscription(), reply_topic=google.topic("replies"), max_concurrency=2)

        async def dispatch(message):
            async def work():
                assert message.thread_id not in active
                active.add(message.thread_id)
                peak.append(len(active))
                order.append(message.message_id)
                await asyncio.sleep(0.1)
                active.discard(message.thread_id)
                await works(adapter)(message)
            tasks.append(asyncio.create_task(work()))
        tasks = []
        host.brain = dispatch
        names = [f"{conversation}-{number}" for number in range(4) for conversation in "abc"]
        async with connected(adapter, host):
            for name in names:
                google.put(adapter._settings.subscription, text="hi", request_id=name, conversation_id=name[0])
            await until(lambda: len(google.published[adapter._settings.reply_topic]) == 12, 30)
        await asyncio.gather(*tasks)
        assert max(peak) == 2
        for conversation in "abc":
            assert [name for name in order if name[0] == conversation] == [f"{conversation}-{n}" for n in range(4)]
    asyncio.run(run())


def test_a_cancel_passes_a_full_house(google, make):
    """All slots are taken and others wait; the cancel still stops the running one at once."""
    async def run():
        host = Host()
        adapter = make(google.subscription(), reply_collection=google.collection(), max_concurrency=1, max_waiting=5)
        async def dispatch(message):
            if message.kind == "command":
                commands.append(message)
                await adapter.processing_finished(message.chat_id, "r-0", "cancelled")
            else:
                await adapter.processing_started(message.chat_id, message.message_id)
                await asyncio.to_thread(hook, "start", adapter, message.thread_id)
        commands, host.brain = [], dispatch
        sub = adapter._settings.subscription
        async with connected(adapter, host):
            google.put(sub, text="hi", request_id="r-0", conversation_id="c-0")
            await until(lambda: adapter._store.running())
            for number in range(1, 5):
                google.put(sub, text="hi", request_id=f"r-{number}", conversation_id=f"c-{number}")
            await until(lambda: google.held(sub) == 4)
            google.put(sub, cancel="r-0")
            await until(lambda: google.document(adapter._settings.reply_collection, "r-0"))
            assert google.document(adapter._settings.reply_collection, "r-0")["error"]["code"] == "cancelled"
            assert (commands[0].text, commands[0].thread_id) == ("/stop", "c-0")
    asyncio.run(run())


def test_what_is_over_the_limit_stays_with_google(google, make):
    async def run():
        host = Host()
        adapter = make(google.subscription(), max_waiting=2)
        sub = adapter._settings.subscription
        async with connected(adapter, host):
            for number in range(5):
                google.put(sub, text="hi", conversation_id="c")
            await until(lambda: google.held(sub) == 2)
            await asyncio.sleep(0.5)
            assert len(adapter._held) == 2 and google.held(sub) == 2
            # After a reconnect Google counts from zero, so more can come than there is room for.
            read = [adapter._read(SimpleNamespace(ack_id="a", message=SimpleNamespace(
                data=data, message_id=name, attributes={}, publish_time=SimpleNamespace(timestamp=time.time))))
                for name, data in (("extra", b"hi"), ("cancel", b'{"cancel": "r-9"}'))]
            adapter._receive(read)
            assert "extra" not in adapter._held and "cancel" in adapter._held
    asyncio.run(run())


# What Hermes says when it never started a message.
NOTICES = {
    "stopped": "Stopped before this turn started. Your message was not processed.",
    "other process": "Stopped waiting for another Hermes process on this session. Your message was not processed.",
    "limit": "Hermes is at the active session limit (2/2). Held by: cli, oldest 3m ago. "
             "Try again when another session finishes.",
    "paused": "⏸️ Hermes is paused (maintenance). New work is on hold; run `hermes resume` to pick things back up."}


@pytest.mark.parametrize("refusal", [*NOTICES, "store"])
def test_only_a_definite_refusal_gets_a_new_message_id(google, make, refusal):
    """Hermes remembers the refused id. The next attempt times out, so only that id may be repeated."""
    from hermes_sdk.platform import Media

    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        adapter.START_SECONDS, adapter.TURNED_AWAY_SECONDS = 0.1, (0.05,)
        hook("start", adapter)
        host, receipts, working = Host(), [], []

        async def dispatch(message):
            if len(host.messages) == 2:
                return
            await adapter.processing_started(message.chat_id, message.message_id)
            if len(host.messages) == 1:
                if refusal == "store":
                    with patch.object(adapter._store, "claim", side_effect=sqlite3.OperationalError()):
                        hook("start", adapter)
                else:
                    await adapter.send(final(message, NOTICES[refusal]))
            else:
                await adapter.processing_finished(message.chat_id, "r-1", "cancelled")  # a late callback
                working.append(adapter._open_turns()[0].working)
                hook("start", adapter)
                hook("reply", adapter, assistant_response="Yes.")
                hook("end", adapter)
                receipts.append(await adapter.send(final(host.messages[0], "stale")))
                receipts.append(await adapter.send(final(message, "Yes.")))
                receipts.append(await adapter.send(final(message, payload=Media("document", "file.pdf"))))
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
        host.brain = dispatch
        item = await one_request(google, adapter, host)
        first, retry, timeout = [m.message_id for m in host.messages]
        assert first == "r-1" and retry.startswith("r-1:") and timeout == retry
        assert working == [True] and not receipts[0].success
        assert [r.message_id for r in receipts[1:]] == [retry, retry]
        assert (item["request_id"], item["text"]) == ("r-1", "Yes.")
        assert "ModifyAckDeadline" not in google.calls
    asyncio.run(run())


@pytest.mark.parametrize("hooks_run, before, dispatches", [(True, 0, 3), (True, 2, 1), (False, 0, 1)])
def test_a_request_that_never_runs_gets_an_outcome(google, make, hooks_run, before, dispatches):
    """After a few attempts, counted across restarts. At once when no hook ever ran here, because then another
    Hermes may have done it."""
    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        adapter.TURNED_AWAY_SECONDS, adapter.MAX_ATTEMPTS = (0.1,), 3
        if hooks_run:
            hook("start", adapter, platform="telegram")  # a turn of any platform counts
        adapter._store.open()
        for _ in range(before):
            adapter._store.attempt("r-1")
        notice = "private notice" if hooks_run else NOTICES["limit"]  # which can come from a proxy too
        host = Host(brain=brain(adapter, notice))
        item = await one_request(google, adapter, host)
        assert (item["status"], item["error"]["code"]) == ("error", "not_run")
        assert item["text"] == "" and "private" not in str(item) and len(host.messages) == dispatches
    asyncio.run(run())


def test_a_proxied_profile_does_not_retry_after_another_profiles_turn(google, make):
    async def run():
        sub = google.subscription()
        local = make(sub, folder="local", reply_collection=google.collection())
        remote = make(sub, folder="remote", reply_collection=google.collection())
        remote.TURNED_AWAY_SECONDS, remote.MAX_ATTEMPTS = (0.05,), 2
        assert (await one_request(google, local, Host(brain=works(local))))["text"] == "Yes."
        host = Host(brain=brain(remote, "from another Hermes"))
        item = await one_request(google, remote, host)
        assert item["error"]["code"] == "not_run" and len(host.messages) == 1
    asyncio.run(run())


def test_a_failed_reload_cannot_hold_messages_forever(google, make):
    async def run():
        sub, docs = google.subscription(), google.collection()
        adapter, host = make(sub, reply_collection=docs), Host()
        adapter.START_SECONDS, adapter.TURNED_AWAY_SECONDS, adapter.MAX_ATTEMPTS = 0.4, (0.05,), 2
        async with connected(adapter, host):
            adapter.profile.dispose()
            google.put(sub, text="hi", request_id="retry", conversation_id="a")
            google.put(sub, text="hi", request_id="late", conversation_id="b", expires_at=time.time() + 0.25)
            stop = google.put(sub, text="hi", request_id="stop", conversation_id="c")
            await until(lambda: stop in adapter._held and adapter._held[stop].waiting, 2)
            google.put(sub, cancel="stop", conversation_id="c")
            await until(lambda: google.document(docs, "retry") and not google.left(sub), 4)
            assert google.document(docs, "retry")["error"]["code"] == "not_run"
            assert google.document(docs, "late")["status"] == "expired"
            assert google.document(docs, "stop")["error"]["code"] == "cancelled"
            assert not host.messages
    asyncio.run(run())


def test_a_dispatch_error_is_not_the_end_of_a_request(google, make):
    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        adapter.TURNED_AWAY_SECONDS, adapter.MAX_ATTEMPTS = (0.1,), 2

        async def broken(message):
            make(adapter._settings.subscription)  # a reload during a failed dispatch is still safe to retry
            raise RuntimeError("private detail")
        host = Host(brain=broken)
        item = await one_request(google, adapter, host)
        assert item["error"]["code"] == "not_run" and "private detail" not in str(item) and len(host.messages) == 2
    asyncio.run(run())


@pytest.mark.parametrize("reloaded", [False, True], ids=["disabled", "reloaded"])
def test_a_turn_processed_without_hooks_during_reload_is_never_repeated(google, make, reloaded):
    async def run():
        sub = google.subscription()
        adapter = make(sub, reply_collection=google.collection())
        adapter.START_SECONDS, adapter.TURNED_AWAY_SECONDS, adapter.MAX_ATTEMPTS = 0.2, (0.1,), 2

        async def without_hooks(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            adapter.profile.dispose()
            if reloaded:
                make(sub)
                await adapter.send(final(message, "private text"))
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
        host = Host(brain=without_hooks)
        item = await one_request(google, adapter, host)
        assert item["error"]["code"] == "interrupted" and "private text" not in str(item)
        assert len(host.messages) == 1 and adapter._store.known("r-1")
    asyncio.run(run())


def test_an_old_cleanup_cannot_disable_the_new_activation(google, make):
    async def run():
        sub = google.subscription()
        old = make(sub)
        new = make(sub, reply_collection=google.collection())
        old.profile.dispose()
        assert (await one_request(google, new, Host(brain=works(new))))["text"] == "Yes."
    asyncio.run(run())


def test_a_request_hermes_sets_aside_runs_later(google, make):
    """After a start Hermes ends the processing of early messages without a word and replays them."""
    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        aside, good = brain(adapter), works(adapter)

        async def replay(message):
            await aside(message)
            await aside.tasks[0]
            await asyncio.sleep(0.5)
            await good(message)
        host = Host(brain=replay)
        item = await one_request(google, adapter, host)
        assert (item["text"], len(host.messages)) == ("Yes.", 1)
    asyncio.run(run())


def test_cancel_before_the_turn_began(google, make):
    """The model never runs: not for a request Hermes is still preparing, nor for one that arrives later, nor for
    one that waits in line."""
    async def run():
        collection = google.collection()
        adapter = make(google.subscription(), reply_collection=collection)
        sub, blocked, tasks = adapter._settings.subscription, [], []

        async def dispatch(message):
            async def work():
                await adapter.processing_started(message.chat_id, message.message_id)
                google.put(sub, text="hi", request_id="r-2", conversation_id="c")
                await until(lambda: len(adapter._held) == 2)
                google.put(sub, cancel="r-2")  # without its conversation, which is known here
                google.put(sub, cancel="r-1", conversation_id="c")
                await until(lambda: google.document(collection, "r-1") and google.document(collection, "r-2"))
                blocked.append(await asyncio.to_thread(hook, "start", adapter))
                await adapter.processing_finished(message.chat_id, message.message_id, "success")
            tasks.append(asyncio.create_task(work()))
        host = Host(brain=dispatch)
        async with connected(adapter, host):
            google.put(sub, cancel="r-0", conversation_id="d")
            await until(lambda: google.document(collection, "r-0"))
            for name, conversation in (("r-0", "d"), ("r-1", "c")):
                google.put(sub, text="hi", request_id=name, conversation_id=conversation)
            await until(lambda: blocked and google.left(sub) == 0)
        assert blocked != [None] and [message.message_id for message in host.messages] == ["r-1"]
        for name, conversation in (("r-0", "d"), ("r-1", "c"), ("r-2", "c")):
            item = google.document(collection, name)
            assert (item["error"]["code"], item["conversation_id"]) == ("cancelled", conversation)
    asyncio.run(run())


def test_a_notice_before_the_turn_is_not_the_answer(google, make):
    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        host = Host(brain=brain(adapter, "Switching to another model", ("start", {}),
                                ("reply", {"assistant_response": "Yes."}), ("end", {}), "Yes."))
        item = await one_request(google, adapter, host)
        assert (item["text"], len(host.messages)) == ("Yes.", 1)
    asyncio.run(run())


def test_a_disconnect_gives_back_what_did_not_begin_and_reports_what_did(google, make):
    async def run():
        collection = google.collection()
        adapter = make(google.subscription(), reply_collection=collection)
        sub = adapter._settings.subscription

        async def work(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            if message.message_id == "r-began":
                await asyncio.to_thread(hook, "start", adapter, message.thread_id)
        host = Host(brain=work)
        assert await host.connect(adapter)
        for name in ("began", "hermes"):
            google.put(sub, text="hi", request_id=f"r-{name}", conversation_id=name)
        await until(lambda: len(host.messages) == 2 and google.left(sub) == 1)
        google.put(sub, text="hi", request_id="r-line", conversation_id="began")
        await until(lambda: len(adapter._held) == 2)
        await adapter.disconnect()
        assert google.document(collection, "r-began")["error"]["code"] == "interrupted"
        assert google.document(collection, "r-hermes") is None and google.document(collection, "r-line") is None
        assert not adapter._store.known("r-hermes") and not adapter._store.known("r-line")
        assert google.left(sub) == 2 and len(set(google.given_back)) == 2
        # Hermes may still get to it, but the request is closed.
        assert await asyncio.to_thread(hook, "start", adapter, "hermes") is not None
    asyncio.run(run())


@pytest.mark.parametrize("answer", ["The answer from there.", NOTICES["limit"]])
def test_an_answer_from_another_profile_does_not_free_the_message_id(google, make, answer):
    """A route can lead to a profile without this plugin. The model ran there, whatever it answered, and only the
    same id makes Hermes ignore the next attempt."""
    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        adapter.TURNED_AWAY_SECONDS, adapter.MAX_ATTEMPTS = (0.05,), 3
        hook("start", adapter)
        host = Host(brain=brain(adapter, answer, metadata={"notify": True, "hermes_profile": "other"}))
        item = await one_request(google, adapter, host)
        assert item["error"]["code"] == "not_run"
        assert [message.message_id for message in host.messages] == ["r-1"] * 3
    asyncio.run(run())


@pytest.mark.parametrize("when", ["dispatched", "timeout", "answered", "refused"])
def test_redelivery_to_a_replacement_in_the_same_process(google, make, when):
    notice = {"answered": "from another profile", "refused": NOTICES["stopped"]}.get(when)

    async def run():
        sub, docs = google.subscription(), google.collection()
        old = make(sub, reply_collection=docs)
        old.START_SECONDS = 0.1 if when == "timeout" else 10
        hook("start", old)
        host = Host(brain=brain(old, notice) if notice else None)
        async with connected(old, host):
            message = google.put(sub, text="hi", request_id="r-1", conversation_id="c")
            await until(lambda: host.messages if when == "dispatched" else old._paused_until)
            old.profile.dispose()
        assert google.given_back == [message] and not old._store.known("r-1")
        replacement = make(sub, reply_collection=docs)
        host = Host(brain=works(replacement))
        async with connected(replacement, host):
            await until(lambda: google.document(docs, "r-1"), 3)
            item = google.document(docs, "r-1")
            if when == "refused":
                assert item["text"] == "Yes." and host.messages[0].message_id.startswith("r-1:")
            else:
                assert not host.messages and item["error"]["code"] == "interrupted"
            assert replacement._store.known("r-1") and not google.left(sub)
    asyncio.run(run())


def test_reload_with_a_running_request_a_waiting_message_and_an_unsent_reply(google, make):
    from hermes_sdk.platform import Outbound

    async def run():
        sub, replies = google.subscription(), google.topic("replies")
        settings = {"reply_topic": replies, "targets": {"door": {"topic": google.topic("door")}}}
        adapter = make(sub, **settings)
        host = Host(brain=works(adapter, "stored"))
        assert await host.connect(adapter)
        google.fail("UNAVAILABLE", "Publish")
        google.put(sub, text="hi", request_id="r-done")
        await until(lambda: google.calls.count("Publish") >= 2 and not adapter._sending)
        assert adapter._store.unsent() == ["r-done"]

        async def begin(message):
            await adapter.processing_started(message.chat_id, message.message_id)
            await asyncio.to_thread(hook, "start", adapter, message.thread_id)
        host.brain = begin
        google.put(sub, text="hi", request_id="r-running", conversation_id="c")
        await until(lambda: adapter._store.running() and not google.left(sub))
        waiting = google.put(sub, text="hi", request_id="r-waiting", conversation_id="c")
        await until(lambda: waiting in adapter._held and adapter._held[waiting].waiting)

        adapter.profile.dispose()
        google.fail()
        channel = adapter._cloud._channel
        with patch.object(channel, "close", wraps=channel.close) as close:
            await adapter.disconnect()
            close.assert_called_once()
        assert not adapter._open_turns() and not adapter._store.running()
        assert google.given_back == [waiting] and not adapter._store.known("r-waiting")
        (record, _), = google.published[replies]
        assert (record["request_id"], record["error"]["code"]) == ("r-running", "interrupted")
        assert adapter._store.unsent() == ["r-done"]
        assert not (await adapter.send(Outbound("door", "too late"))).success

        replacement = make(sub, **settings)
        host = Host(brain=works(replacement, "waited"))
        async with connected(replacement, host):
            await until(lambda: not google.left(sub) and len(google.published[replies]) == 3)
            await until(lambda: not replacement._store.unsent())
        assert [message.message_id for message in host.messages] == ["r-waiting"]
        assert sorted((r["request_id"], r["text"]) for r, _ in google.published[replies][1:]) == [
            ("r-done", "stored"), ("r-waiting", "waited")]
    asyncio.run(run())


def test_a_scheduled_message_after_disposal(google, make):
    from hermes_sdk.platform import Outbound

    async def run():
        topic = google.topic("door")
        adapter = make(google.subscription(), targets={"door": {"topic": topic}})
        async with connected(adapter, Host()):
            adapter.profile.dispose()
            receipt = await adapter.send(Outbound("door", "Still here."))
            assert receipt.success and google.published[topic][0][0]["text"] == "Still here."
            google.fail("PERMISSION_DENIED", "Publish")
            receipt = await adapter.send(Outbound("door", "Nobody hears this."))
            assert not receipt.success and "PERMISSION_DENIED" in receipt.error
    asyncio.run(run())


@pytest.mark.parametrize("report, expected", [
    (None, "Yes."), ({"failed": True}, "agent_failed"), ({"turn_id": "another"}, "interrupted")],
    ids=["already-ended", "failed-during-reload", "unrelated-report"])
def test_the_final_send_can_finish_after_disposal(google, make, report, expected):
    async def run():
        sub, docs = google.subscription(), google.collection()
        adapter = make(sub, reply_collection=docs)
        host = Host()
        async with connected(adapter, host):
            google.put(sub, text="hi", request_id="r-1", conversation_id="c")
            await until(lambda: host.messages)
            message, = host.messages
            await adapter.processing_started(message.chat_id, message.message_id)
            assert hook("start", adapter) is None
            hook("reply", adapter, assistant_response="Yes.")
            if report is None:
                hook("end", adapter)
            adapter.profile.dispose()
            if report is not None:
                hook("end", make(sub), **report)
            assert (await adapter.send(final(message, "Yes."))).success
            await adapter.processing_finished(message.chat_id, message.message_id, "success")
            await until(lambda: google.document(docs, "r-1"))
            record = google.document(docs, "r-1")
            assert (record["text"] or record["error"]["code"]) == expected
    asyncio.run(run())


def test_only_the_final_reply_of_an_open_request_is_taken(google, make):
    from hermes_sdk.platform import ApprovalCard, Media
    from pubsub import adapter as module
    from pubsub.messages import Request

    async def run():
        adapter = make(google.subscription())
        adapter._store.open()
        host = Host()
        adapter._dispatch = host.dispatch
        asked = SimpleNamespace(chat_id=adapter._name, message_id="r-1", thread_id="c")
        assert not (await adapter.send(final(asked, "nothing is open"))).success
        turn = opened(module, adapter, Request("r-1", "c", "hi"))
        assert turn.begin("t-1")
        for wrong in ({"metadata": None}, {"interim": True}, {"thread_id": "d"}, {"reply_to": "r-0"}, {"reply_to": None},
                      {"payload": Media("voice", "/tmp/a.ogg")}):
            receipt = await adapter.send(final(asked, "not this", **wrong))
            assert not receipt.success and receipt.permanent
        assert turn.final is None
        assert (await adapter.send(final(asked, "this"))).success and turn.final == "this"
        assert (await adapter.send(final(asked, payload=Media("document", "/tmp/a.pdf")))).success
        assert turn.attachments == [("/tmp/a.pdf", "")]
        assert (await adapter.send(final(asked, payload=ApprovalCard("k", "1", ()), interim=True))).success
        await asyncio.gather(*adapter._denials)
        denial, = host.messages
        assert denial.text.startswith("/deny ") and (denial.chat_id, denial.thread_id) == (adapter._name, "c")
        assert denial.allow_gateway_control is None and denial.message_id is None
    asyncio.run(run())


def opened(module, adapter, request):
    turn = module._Turn(request, adapter._store)
    module._TURNS[str(adapter.profile.data_dir), adapter._name, request.conversation_id] = turn
    return turn


def test_two_profiles_with_a_subscription_of_the_same_name_stay_apart(make):
    from pubsub import adapter as module
    from pubsub.messages import Request

    async def run():
        one = make("projects/project-a/subscriptions/requests", folder="a")
        two = make("projects/project-b/subscriptions/requests", folder="b")
        turns = []
        for adapter in (one, two):
            adapter._store.open()
            turns.append(opened(module, adapter, Request("r-1", "c", "hi")))
        assert hook("start", two) is None
        assert [turn.began for turn in turns] == [False, True]
        assert one._open_turns() == turns[:1]
    asyncio.run(run())


def test_the_last_check_before_the_model(google, make):
    """``turn.before_start`` stops a request that expired on its way, a repeated one, and a turn whose request
    is closed."""
    from pubsub import adapter as module
    from pubsub.messages import Request

    async def run():
        adapter = make(google.subscription())
        adapter._store.open()
        assert hook("start", adapter, platform="subagent") is None
        assert hook("start", adapter) is not None  # no open request
        turn = opened(module, adapter, Request("r-1", "c", "hi", expires_at=time.time() + 60))
        assert hook("start", adapter, turn_id="t-1") is None and turn.began and adapter._store.known("r-1")
        hook("reply", adapter, assistant_response="earlier attempt")
        assert hook("start", adapter, turn_id="t-2") is None  # Hermes started the same request over
        hook("reply", adapter, turn_id="t-1", assistant_response="old")
        hook("end", adapter, turn_id="t-1", failed=True)
        assert (turn.answer, turn.ended) == (None, None)
        turn.close()
        assert hook("start", adapter) is not None
        turn = opened(module, adapter, Request("r-1", "c", "hi"))
        assert hook("start", adapter) is not None and turn.problem == "duplicate" and not turn.began
        turn = opened(module, adapter, Request("r-2", "c", "hi", expires_at=time.time() - 1))
        assert hook("start", adapter) is not None and turn.problem == "expired" and not adapter._store.known("r-2")
        adapter._store._path.unlink()
        adapter._store._path.mkdir()
        turn = opened(module, adapter, Request("r-3", "c", "hi"))
        assert hook("start", adapter) is not None and turn.problem == "store"
    asyncio.run(run())


def test_a_restarted_turn_cannot_publish_the_previous_answer(google, make):
    async def run():
        adapter = make(google.subscription(), reply_collection=google.collection())
        host = Host(brain=brain(adapter, ("start", {}), ("reply", {"assistant_response": "old"}),
                                ("start", {"turn_id": "new"}), ("end", {"turn_id": "new"}), "Reasoning: old"))
        item = await one_request(google, adapter, host)
        assert not item["text"] and item["error"]["code"] == "interrupted"
    asyncio.run(run())


def test_a_runtime_that_returns_before_the_finalizer(google, make):
    async def run():
        sub, docs = google.subscription(), google.collection()
        adapter, host = make(sub, reply_collection=docs), Host()
        async with connected(adapter, host):
            for number, (text, flags, expected) in enumerate([
                    ("answer", {"completed": True}, "answer"), ("", {"completed": True}, "empty_reply"),
                    ("failure", {"failed": True}, "agent_failed"), ("partial", {"interrupted": True}, "interrupted")]):
                end = {"turn_exit_reason": "early_return", **flags}
                host.brain = brain(adapter, ("start", {}), ("end", end), text)
                request_id = f"early-{number}"
                google.put(sub, text="hi", request_id=request_id)
                await until(lambda: google.document(docs, request_id))
                item = google.document(docs, request_id)
                assert (item["text"] or item["error"]["code"]) == expected
    asyncio.run(run())


REPORT = "See /tmp/r.pdf and ![x](https://example.com/a.png) now."


@pytest.mark.parametrize("fields, expected", [
    ({"ended": {}, "answer": "Yes.", "final": "Yes."}, ("Yes.", "")),
    ({"ended": {}, "final": "Reasoning: hm\n\nYes."}, ("", "interrupted")),
    ({"ended": {}, "answer": "", "final": "Reasoning: hm"}, ("", "empty_reply")),
    ({"ended": {}}, ("", "empty_reply")),
    ({"ended": {}, "answer": "Yes.", "final": "Reasoning: hm\n\nYes.\n\n_fake, 2 s_"}, ("Yes.", "")),
    ({"ended": {}, "answer": "key sk-1", "final": "key ***"}, ("key ***", "")),  # Hermes redacted it
    ({"ended": {}, "answer": "NO_REPLY"}, ("", "empty_reply")),
    ({"ended": {}, "answer": REPORT, "final": "See  and  now.",
      "attachments": [("https://example.com/a.png", "x"), ("/tmp/r.pdf", "")]}, (REPORT, "")),
    ({"ended": {}, "answer": "key sk-1 in /tmp/r.pdf", "final": "key *** in",
      "attachments": [("/tmp/r.pdf", "")]}, ("key *** in\n/tmp/r.pdf", "")),
    ({"ended": {}, "answer": "MEDIA:/tmp/r.pdf", "attachments": [("/tmp/r.pdf", "")]}, ("/tmp/r.pdf", "")),
    ({"ended": {}, "answer": "Look: ![key sk-1](/a.png)", "final": "Look:",
      "attachments": [("/a.png", "key ***")]}, ("Look:\nkey *** /a.png", "")),
    # Hermes cut the path out of the final reply, and there was no reply_ready.
    ({"ended": {"turn_exit_reason": "early_return"}, "final": "Here it is:", "attachments": [("/tmp/r.pdf", "")]},
     ("Here it is:\n/tmp/r.pdf", "")),
    ({"ended": {"turn_exit_reason": "early_return"}, "attachments": [("/tmp/r.pdf", "")]}, ("/tmp/r.pdf", "")),
    ({"ended": {"failed": True}, "final": "Sorry, the provider failed"}, ("", "agent_failed")),
    ({"ended": {"interrupted": True}, "final": "partial"}, ("", "interrupted")),
    ({"stopped": True, "ended": {}, "answer": "Yes.", "final": "Yes."}, ("", "interrupted")),
    ({"cancelled": True, "ended": {"interrupted": True}}, ("", "cancelled")),
    ({"cancelled": True, "ended": {}, "answer": "Yes.", "final": "Yes."}, ("Yes.", "")),  # it was done first
    ({"final": "Something went wrong"}, ("", "interrupted"))])  # it began and nobody knows how it ended
def test_outcome(google, make, fields, expected):
    from hermes_sdk.hooks import TurnEnded
    from pubsub import adapter as module
    from pubsub.messages import Request

    async def run():
        turn = module._Turn(Request("r-1", "c", "hi"), None)
        turn.__dict__.update(fields)
        if "ended" in fields:
            turn.ended = TurnEnded(**fields["ended"])
        return make(google.subscription())._outcome(turn)
    assert asyncio.run(run()) == expected


@pytest.mark.parametrize("display", ["{}", "Reasoning: hm\n\n{}\n\n_fake, 2 s_"])
def test_links_and_files_go_back_into_the_answer(tmp_path, display):
    """With Hermes' own code for cutting them out. What it hid stays hidden, also in the label of an image."""
    from agent.redact import redact_sensitive_text
    from gateway.platforms.base import BasePlatformAdapter as Hermes
    from pubsub.messages import with_attachments
    path, image = tmp_path / "r.pdf", "https://example.com/a.png"
    path.write_bytes(b"x")
    secrets = "sk-proj-" + "aB3dE5gH7jK9mN1pQ3sT5vW7xY9z" * 2, '{"password": "!@#%^&()-+"}'
    for label in ("the report", *secrets):
        for answer in (f"See ![{label}]({image}) now.", f"![{label}]({image})", f"![Sales]({image}) ![{label}]({image})",
                       f"{label} is in {path}.", f"{label} ![]({image})", f"See [{label}]({path}).", f"{label} MEDIA:{path}"):
            media, final = Hermes.extract_media(display.format(redact_sensitive_text(answer, force=True)))
            images, final = Hermes.extract_images(final)
            files, final = Hermes.extract_local_files(final)
            result = with_attachments(answer, final, [*images, *((name, "") for name in (*dict(media), *files))])
            assert (image if image in answer else str(path)) in result and (label not in result or label == "the report")
            if display == "{}":
                assert ("Sales" in result) == ("Sales" in answer)
                if label == "the report" and f"]({path})" not in answer:
                    assert result == answer.replace("MEDIA:", "")


# -- Replies ------------------------------------------------------------------


def test_replies_of_an_earlier_process_go_out_at_the_next_start(google, make):
    async def run():
        topic = google.topic("replies")
        adapter = make(google.subscription(), reply_topic=topic)
        finished(adapter, "r-done")
        adapter._store.claim("r-running", "c")
        async with connected(adapter, Host()):
            await until(lambda: len(google.published[topic]) == 2)
            await until(lambda: not adapter._store.unsent())
        replies = {record["request_id"]: (record, attributes) for record, attributes in google.published[topic]}
        assert replies["r-done"][0]["text"] == "hello"
        assert replies["r-running"][0]["error"]["code"] == "interrupted"
        # A caller can have a subscription that gets only its own replies.
        assert replies["r-done"][1] == {"request_id": "r-done", "conversation_id": "c", "origin": "hermes-pubsub"}
    asyncio.run(run())


def test_a_reply_that_could_not_be_sent_is_sent_later(google, make, monkeypatch):
    from pubsub import adapter as module
    pauses, sleep = [], asyncio.sleep

    async def quick(seconds):
        pauses.append(seconds)
        await sleep(min(seconds, 0.2))
    monkeypatch.setattr(module.asyncio, "sleep", quick)

    async def run():
        topic = google.topic("replies")
        adapter = make(google.subscription(), reply_topic=topic)
        async with connected(adapter, Host(brain=works(adapter))):
            google.fail("UNAVAILABLE", "Publish")
            google.put(adapter._settings.subscription, text="hi", request_id="r-1")
            await until(lambda: google.calls.count("Publish") > 3)
            assert adapter._store.unsent() == ["r-1"]
            google.fail()
            await until(lambda: google.published[topic] and not adapter._store.unsent())
        assert google.published[topic][0][0]["text"] == "Yes."
        assert {10, 20} <= set(pauses)
    asyncio.run(run())


def test_one_refused_reply_does_not_hold_up_the_others(google, make):
    async def run():
        adapter = make(google.subscription(), reply_topic=google.topic("replies"))
        tried = []

        async def deliver(record):
            tried.append(record["request_id"])
            return codes.get(record["request_id"], "")
        adapter._deliver = deliver
        for name in ("a", "b", "c"):
            finished(adapter, name)
        codes = {"a": "INVALID_ARGUMENT"}
        assert not await adapter._flush() and tried == ["a", "b", "c"]
        tried.clear()
        codes = {"a": "UNAVAILABLE"}
        assert not await adapter._flush() and tried == ["a"]
        codes = {}
        assert await adapter._flush()
    asyncio.run(run())


def test_a_reply_is_not_sent_twice_when_the_outbox_races_the_request(google, make):
    from pubsub.cloud import Cloud

    async def run():
        topic = google.topic("replies")
        adapter = make(google.subscription(), reply_topic=topic)
        adapter._cloud = Cloud(adapter._key, "pubsub.googleapis.com")
        finished(adapter, "older")
        finished(adapter, "newer")
        deliver, sent = adapter._deliver, []

        async def slow(record):
            sent.append(record["request_id"])
            if record["request_id"] == "older":  # meanwhile the request's own task delivers the other one
                adapter._store.sent("newer")
            return await deliver(record)
        adapter._deliver = slow
        assert await adapter._flush()
        assert sent == ["older"]
        assert adapter._store.unsent() == [] and len(google.published[topic]) == 1
        adapter._cloud.close()
    asyncio.run(run())


def test_leftover_replies_wait_when_there_is_no_reply_target(google, make):
    async def run():
        adapter = make(google.subscription())
        finished(adapter, "r-1")
        async with connected(adapter, Host()):
            await asyncio.sleep(0.3)
        assert "Publish" not in google.calls and adapter._store.unsent() == ["r-1"]
    asyncio.run(run())


def test_the_first_document_stands(google, make):
    from pubsub.cloud import Cloud

    async def run():
        collection = google.collection()
        adapter = make(google.subscription(), reply_collection=collection, reply_ttl_seconds=100)
        adapter._cloud = Cloud(adapter._key, "pubsub.googleapis.com")
        finished(adapter, "r-1", "first")
        record = adapter._store.reply("r-1")
        assert await adapter._deliver(record) == "" and await adapter._deliver({**record, "text": "second"}) == ""
        item = google.document(collection, "r-1")
        assert item.pop("ttl").timestamp() == record["completed_at"] + 100
        assert item == record
        google.fail("PERMISSION_DENIED", "createDocument")
        assert await adapter._deliver({**record, "request_id": "r-2"}) == "PERMISSION_DENIED"
        adapter._cloud.close()
    asyncio.run(run())


@pytest.mark.parametrize("mode", ["topic", "collection"])
def test_the_largest_reply_fits(google, make, mode):
    from pubsub.cloud import Cloud
    from pubsub.settings import REPLY_CHARS_LIMIT
    text = "\U0001f600" * REPLY_CHARS_LIMIT
    assert len(text.encode()) + 10_000 < 1_048_576  # a Firestore document

    async def run():
        topic, collection = google.topic("replies"), google.collection()
        adapter = make(google.subscription(), **(
            {"reply_topic": topic} if mode == "topic" else {"reply_collection": collection}))
        adapter._cloud = Cloud(adapter._key, "pubsub.googleapis.com")
        finished(adapter, "r-1", text)
        assert await adapter._deliver(adapter._store.reply("r-1")) == ""
        record = google.published[topic][0][0] if mode == "topic" else google.document(collection, "r-1")
        assert record["text"] == text
        adapter._cloud.close()
    asyncio.run(run())


def test_large_requests_arrive_whole(google, make):
    """Two in one delivery, which is more than gRPC takes unless it is told to."""
    text = "\U0001f600" * 1_000_000

    async def run():
        host = Host()
        adapter = make(google.subscription(), max_text_chars=1_000_000)
        for name in "ab":
            google.put(adapter._settings.subscription, text, conversation_id=name)
        async with connected(adapter, host):
            await until(lambda: len(adapter._held) == 2 and host.messages)
        assert host.messages[0].text == text
    asyncio.run(run())


# -- Messages of its own ------------------------------------------------------


def outbound(make, message, more_secrets=None, **extra):
    """Send one message the way Hermes does without a gateway."""
    from pubsub import adapter
    services, platform = make.profile(extra.pop("subscription", "projects/test-project/subscriptions/requests"),
                                      more_secrets, **extra)
    return asyncio.run(adapter._send_outbound(services, message, platform))


def test_a_message_of_its_own(google, make):
    from hermes_sdk.platform import Outbound
    topic = google.topic()
    receipt = outbound(make, Outbound("door", " The **door** is open. "), targets={"door": {"topic": topic}})
    (body, attributes), = google.published[topic]
    assert receipt.success and receipt.message_id == body["id"]
    assert attributes == {"kind": "door", "origin": "hermes-pubsub"}
    assert abs(body.pop("created_at") - time.time()) < 5
    assert body == {"id": receipt.message_id, "kind": "door", "text": "The **door** is open.", "truncated": False}


def test_a_message_of_its_own_is_cut_and_stripped_like_an_answer(google, make):
    from hermes_sdk.platform import Outbound
    topic = google.topic()
    outbound(make, Outbound("door", "It is **warm**. And more."), targets={"door": {"topic": topic}},
             strip_markdown=True, max_reply_chars=15)
    body = google.published[topic][0][0]
    assert (body["text"], body["truncated"]) == ("It is warm.", True)


def test_messages_that_cannot_be_sent(google, make):
    from hermes_sdk.platform import Media, Outbound
    targets = {"targets": {"door": {"topic": google.topic()}}}
    for message, extra in (
            (Outbound("door", "hi"), {}), (Outbound("window", "hi"), targets), (Outbound("door", "  "), targets),
            (Outbound("door", "hi"), {**targets, "max_reply_chars": "lots"}),
            (Outbound("door", "hi"), {**targets, "unknown": 1}),
            (Outbound("door", "", payload=Media("image", "/a.png")), targets)):
        receipt = outbound(make, message, **extra)
        assert (receipt.success, receipt.permanent) == (False, True) and receipt.error
    assert google.calls == []
    google.fail("PERMISSION_DENIED", "Publish")
    receipt = outbound(make, Outbound("door", "hi"), **targets)
    assert (receipt.success, receipt.permanent) == (False, False)
    assert "PERMISSION_DENIED" in receipt.error and "secret-resource-name" not in receipt.error
    assert google.calls == ["Publish"]  # nothing to wait for


def test_a_message_of_its_own_is_tried_again_after_a_hiccup(google, make):
    from hermes_sdk.platform import Outbound
    google.fail("UNAVAILABLE", "Publish")
    assert not outbound(make, Outbound("door", "hi"), targets={"door": {"topic": google.topic()}}).success
    assert google.calls == ["Publish", "Publish"]


def test_the_agent_hears_only_about_targets_with_a_purpose(make):
    from hermes_sdk.platform import PlatformSettings
    from pubsub import adapter
    topic = {"topic": "projects/test-project/topics/messages"}

    def prompt(**extra):
        platform = PlatformSettings(enabled=True, extra=extra)
        return adapter._outbound_prompt(None, SimpleNamespace(
            cli_prefix="hermes -p x", settings=SimpleNamespace(platform=lambda name: platform)))
    text = prompt(targets={"door": {**topic, "when": "The door is open."}, "quiet": topic})
    assert "`pubsub:door`: The door is open." in text and "hermes -p x send --to pubsub:door" in text
    assert "quiet" not in text
    assert prompt(targets={"quiet": topic}) == prompt() == prompt(broken=1) == ""


def test_targets():
    from pubsub import adapter
    assert adapter._parse_target(" Door ") == ("door", None) and adapter._parse_target("a_b-2")
    assert adapter._parse_target("projects/a/topics/b") is None and adapter._parse_target("") is None
