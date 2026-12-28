"""End to end: ``hermes gateway run`` as its own process, with the plugin dropped into a temporary
HERMES_HOME. Only the model endpoint and Google are local stand-ins; no Hermes code is patched."""

import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from conftest import ROOT, needs_hermes, wait_for

pytestmark = needs_hermes
READY = "Listening on subscription"


class Gateway:
    def __init__(self, home, google, model, extra, config=None, **env):
        # Not $HOME/.hermes: Hermes refuses to open that one when it notices it runs under a test.
        self.home = home / "hermes-home"
        self.home.mkdir(parents=True)
        shutil.copytree(ROOT / "pubsub", self.home / "plugins" / "pubsub", ignore=shutil.ignore_patterns("__pycache__"))
        settings = {
            "model": {"provider": "custom", "base_url": model.url, "api_key": "none", "default": "fake",
                      "context_length": 200_000},
            "plugins": {"enabled": ["pubsub-platform"]},
            "terminal": {"cwd": str(home)},
            "agent": {"api_max_retries": 1},
        }
        settings.update(config or {})
        settings["platforms"] = {"pubsub": {
            "enabled": True, "extra": extra, **settings.get("platforms", {}).get("pubsub", {})}}
        self.settings = settings
        (self.home / "config.yaml").write_text(json.dumps(settings))  # JSON is YAML
        env = {"PUBSUB_SERVICE_ACCOUNT_JSON": json.dumps(google.key),
               "PUBSUB_ALLOWED_USERS": extra["subscription"].rpartition("/")[2], **env}
        # As a user has it: the plugin's own values in .env, the rest from the host.
        own = [name for name in env if name.startswith("PUBSUB_") and name != "PUBSUB_EMULATOR_HOST"]
        (self.home / ".env").write_text("".join(f"{name}='{env.pop(name)}'\n" for name in own))
        paths = [p for p in sys.path if p and not p.startswith(str(ROOT))]
        self.env = {
            "PATH": os.environ["PATH"], "HOME": str(home), "HERMES_HOME": str(self.home), "TMPDIR": str(home),
            "PYTHONPATH": os.pathsep.join(paths), "PYTHONUNBUFFERED": "1", **google.environment(), **env}
        self.log_path = home / "gateway.log"
        self.process, self.socket_dirs = None, set()

    def start(self, ready=READY):
        before = self.log().count(ready)
        with self.log_path.open("ab") as log:
            self.process = subprocess.Popen(
                [sys.executable, "-m", "hermes_cli.main", "gateway", "run", "-vv", "--force"],
                env=self.env, cwd=self.home.parent, stdout=log, stderr=log, stdin=subprocess.DEVNULL)
        wait_for(lambda: self.log().count(ready) > before or self.process.poll() is not None
                 or "No messaging platforms enabled" in self.log(), 60, "the gateway to start")
        assert self.log().count(ready) > before, self.log()[-4000:]
        pointer = self.home / "gateway.sock.path"  # Hermes puts its control socket in /tmp when the home's path is long
        if pointer.exists():
            self.socket_dirs.add(Path(pointer.read_text().strip()).parent)
        return self

    def stop(self, sig=signal.SIGTERM, timeout=60):
        if self.process and self.process.poll() is None:
            self.process.send_signal(sig)
            self.process.wait(timeout)

    def hermes(self, *args):
        done = subprocess.run([sys.executable, "-m", "hermes_cli.main", *args], env=self.env, cwd=self.home.parent,
                              capture_output=True, text=True, timeout=90, stdin=subprocess.DEVNULL)
        return done.returncode, done.stdout + done.stderr

    def reload(self, restarted=False):
        """Ask for the same reload as plugins enable, and check what happened to the adapter."""
        from gateway.control_socket import reload_gateway_plugins
        result = reload_gateway_plugins(self.home)
        assert result and result["reloaded"] and not result["platforms_pending"], result
        assert result["platforms_restarted"] == (["pubsub"] if restarted else []), result
        return result["plugins"]

    def update(self):
        with (self.home / "plugins" / "pubsub" / "adapter.py").open("a") as source:
            source.write("\n# New revision\n")
        self.reload(restarted=True)

    def install_other(self):
        other = self.home / "plugins" / "other"
        version = "0.0.2" if other.exists() else "0.0.1"
        other.mkdir(exist_ok=True)
        (other / "plugin.yaml").write_text(f"name: other\nversion: {version}\ndescription: Other plugin\n")
        (other / "__init__.py").write_text("def register(ctx):\n    pass\n")
        assert "other" in self.reload()

    def log(self):
        return self.log_path.read_text(errors="replace") if self.log_path.exists() else ""

    def plugin_log(self):
        """What the plugin itself logs at INFO and above."""
        return "\n".join(line for line in self.log().splitlines()
                         if "hermes_plugins.pubsub" in line and " DEBUG " not in line)

    def rows(self):
        path = next(self.home.glob("plugin-data/*/requests.db"))
        with sqlite3.connect(path) as conn:
            return dict(conn.execute("SELECT request_id, state FROM requests"))


@pytest.fixture
def model():
    from fake_model import FakeModel
    fake = FakeModel()
    yield fake
    fake.close()


@pytest.fixture
def gateway(tmp_path_factory, google, model):
    """Factory: ``gateway({settings}, **env)`` starts one; all are stopped at the end."""
    started = []

    def make(extra, config=None, ready=READY, **env):
        started.append(Gateway(tmp_path_factory.mktemp("gw"), google, model, extra, config, **env))
        return started[-1].start(ready)

    yield make
    for one in started:
        try:
            one.stop(timeout=15)
        except subprocess.TimeoutExpired:
            one.stop(signal.SIGKILL)
        for path in one.socket_dirs:
            shutil.rmtree(path, ignore_errors=True)


def with_documents(google):
    """``(subscription, collection, settings)``."""
    sub, collection = google.subscription(), google.collection()
    return sub, collection, {"subscription": sub, "reply_collection": collection}


def reply(google, collection, request_id, timeout=40.0):
    return wait_for(lambda: google.document(collection, request_id), timeout, f"the reply to {request_id}")


def test_answers_and_follow_ups(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gw = gateway(settings)
    google.put(sub, text="[[say The answer is 42.]]", request_id="quick", conversation_id="a", sender="tester")
    item = reply(google, docs, "quick")
    assert (item["status"], item["text"], item["conversation_id"], item["error"], item["truncated"]) == (
        "ok", "The answer is 42.", "a", None, False)
    assert item["ttl"].timestamp() == item["completed_at"] + 86_400

    # A follow-up in the same conversation sees the history; another conversation does not.
    google.put(sub, text="[[history now]]", request_id="follow", conversation_id="a")
    assert reply(google, docs, "follow")["text"] == "say The answer is 42. | history now"
    google.put(sub, text="[[history alone]]", request_id="other", conversation_id="b")
    assert reply(google, docs, "other")["text"] == "history alone"

    # Slash text is only text.
    google.put(sub, text="/stop [[say not a command]]", request_id="slash", conversation_id="h")
    assert reply(google, docs, "slash")["text"] == "not a command"
    google.put(sub, text="restart gateway", request_id="restart", conversation_id="h")
    assert reply(google, docs, "restart")["text"].startswith("no command")

    assert gw.process.poll() is None and google.left(sub) == 0
    # The reply is there a moment before the plugin notes that it was sent.
    wait_for(lambda: set(gw.rows().values()) == {"done"}, what="the outcomes")
    assert "quick" in gw.plugin_log()
    assert "[[" not in gw.plugin_log() and "The answer is 42" not in gw.plugin_log()
    assert "PRIVATE KEY" not in gw.log() and google.key["private_key"][60:100] not in gw.log()


def test_overlapping_requests(google, model, gateway):
    """Two in one conversation while a third runs in another, and one that expires while it waits. The first
    turn is longer than the adapter's checks for a turn that Hermes dropped."""
    sub, docs, settings = with_documents(google)
    gateway(settings)
    google.put(sub, text="[[slow 12 first]]", request_id="o-1", conversation_id="c")
    wait_for(lambda: "slow 12 first" in model.turns, what="the slow turn")
    google.put(sub, text="[[say second]]", request_id="o-2", conversation_id="c")
    google.put(sub, text="[[say too late]]", request_id="o-4", conversation_id="c", expires_at=time.time() + 1)
    google.put(sub, text="[[say elsewhere]]", request_id="o-3", conversation_id="d")
    assert reply(google, docs, "o-3")["text"] == "elsewhere"
    assert google.document(docs, "o-1") is None and google.document(docs, "o-2") is None
    assert reply(google, docs, "o-1")["text"] == "first"
    assert reply(google, docs, "o-2")["text"] == "second"
    assert reply(google, docs, "o-4")["status"] == "expired"
    assert sorted(model.turns) == ["say elsewhere", "say second", "slow 12 first"]


def test_cancel(google, model, gateway):
    """The running turn stops, the one behind it runs and remembers the conversation. Too late changes nothing."""
    sub, docs, settings = with_documents(google)
    gw = gateway(settings)
    google.put(sub, text="[[say hello]]", request_id="c-1", conversation_id="k")
    assert reply(google, docs, "c-1")["text"] == "hello"
    google.put(sub, text="[[slow 60 never heard]]", request_id="c-2", conversation_id="k")
    wait_for(lambda: "slow 60 never heard" in model.turns, what="the slow turn")
    google.put(sub, text="[[say dropped in line]]", request_id="c-3", conversation_id="k")
    google.put(sub, text="[[history after]]", request_id="c-4", conversation_id="k")
    wait_for(lambda: google.held(sub) == 2, what="the waiting requests to be received")
    began = time.monotonic()
    for name in ("c-1", "c-3", "c-2"):
        google.put(sub, cancel=name, conversation_id="k")
    assert reply(google, docs, "c-2")["error"]["code"] == "cancelled" and time.monotonic() - began < 15
    assert reply(google, docs, "c-3")["error"]["code"] == "cancelled"
    after = reply(google, docs, "c-4")
    assert after["status"] == "ok" and after["text"].startswith("say hello") and after["text"].endswith("history after")
    assert google.document(docs, "c-1")["text"] == "hello" and "say dropped in line" not in model.turns
    wait_for(lambda: google.left(sub) == 0, what="an empty subscription")

    # A command it runs is stopped too.
    google.put(sub, text=f"[[run sleep 5 && touch {gw.home.parent}/late]]", request_id="c-5", conversation_id="k")
    wait_for(lambda: any(turn.startswith("run sleep") for turn in model.turns), what="the command")
    time.sleep(1.5)
    google.put(sub, cancel="c-5", conversation_id="k")
    assert reply(google, docs, "c-5")["error"]["code"] == "cancelled"
    time.sleep(5)
    assert not (gw.home.parent / "late").exists()


def test_requests_that_hermes_turns_away_run_later(google, model, gateway):
    """During hermes pause and at the limit for sessions."""
    sub, docs, settings = with_documents(google)
    gw = gateway(settings, {"max_concurrent_sessions": 1})
    google.put(sub, text="[[say hello]]", request_id="a-0", conversation_id="a")
    assert reply(google, docs, "a-0")["text"] == "hello"
    assert gw.hermes("pause")[0] == 0
    google.put(sub, text="[[say resumed]]", request_id="a-1", conversation_id="a")
    wait_for(lambda: "did not take request a-1" in gw.plugin_log(), what="the refusal")
    assert gw.hermes("resume")[0] == 0
    item = reply(google, docs, "a-1")
    assert (item["status"], item["text"]) == ("ok", "resumed")
    google.put(sub, text="[[slow 6 first]]", request_id="a-2", conversation_id="b")
    wait_for(lambda: "slow 6 first" in model.turns, what="the slow turn")
    google.put(sub, text="[[say second]]", request_id="a-3", conversation_id="c")
    assert reply(google, docs, "a-2")["text"] == "first"
    item = reply(google, docs, "a-3")
    assert (item["status"], item["text"]) == ("ok", "second") and "did not take request a-3" in gw.plugin_log()
    assert sorted(model.turns) == ["say hello", "say resumed", "say second", "slow 6 first"]


def test_only_the_final_answer(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gw = gateway(settings)
    google.put(sub, text="[[run echo tool-output-7]]", request_id="tool", conversation_id="e")
    item = reply(google, docs, "tool")
    assert item["status"] == "ok" and item["text"].startswith("Done:") and "tool-output-7" in item["text"]
    assert "Let me look" not in item["text"]

    # Nobody can answer a question or approve a command, and neither waits for a timeout.
    google.put(sub, text="[[clarify x]]", request_id="clarify", conversation_id="f")
    text = reply(google, docs, "clarify")["text"]
    assert text.startswith("Nobody answered") and "could not be delivered" in text
    victim = gw.home.parent / "victim"
    victim.mkdir()
    google.put(sub, text=f"[[run rm -rf {victim}]]", request_id="approval", conversation_id="g")
    item = reply(google, docs, "approval")
    assert item["status"] == "ok" and "BLOCKED" in item["text"] and victim.exists(), item

    # Hermes would take the path and the image out of the text to send them as attachments.
    report = gw.home.parent / "report.pdf"
    report.write_bytes(b"%PDF-1.4")
    google.put(sub, text=f"[[file {report}]]", request_id="file", conversation_id="k")
    assert reply(google, docs, "file")["text"] == (
        f"The report is at {report} and the chart is ![chart](https://example.com/a.png) here.")


def test_the_key_is_kept_from_the_commands_the_agent_runs(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gateway(settings)
    google.put(sub, text="[[run echo key=${PUBSUB_SERVICE_ACCOUNT_JSON:-none}]]", request_id="key")
    assert "key=none" in reply(google, docs, "key")["text"]


def test_a_subagent_is_waited_for_and_does_not_answer_the_request(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gateway(settings)
    google.put(sub, text="[[delegate slow 2 child-answer]]", request_id="parent", conversation_id="a")
    item = reply(google, docs, "parent")
    assert "slow 2 child-answer" in model.turns
    assert item["status"] == "ok" and item["text"].startswith("Done:") and "child-answer" in item["text"], item


def test_codex_app_server_returns_its_answer_without_a_reply_hook(google, model, gateway, tmp_path):
    # A single turn over the app-server protocol. The native runtime bypasses Hermes' turn finalizer.
    binary = tmp_path / "codex"
    binary.write_text(f"#!{sys.executable}\n" + """
import json, sys

def send(**message):
    print(json.dumps(message), flush=True)

if "--version" in sys.argv:
    print("codex-cli 0.150.0")
    sys.exit()
for line in sys.stdin:
    request = json.loads(line)
    if "id" not in request:
        continue
    method, ident = request.get("method"), request["id"]
    if method == "thread/start":
        send(id=ident, result={"thread": {"id": "thread"}})
    elif method == "turn/start":
        turn = {"id": "turn"}
        ids = {"threadId": "thread", "turnId": "turn"}
        send(id=ident, result={"turn": turn})
        send(method="turn/started", params={**ids, "turn": turn})
        item = {"type": "agentMessage", "id": "answer", "text": "Paris."}
        send(method="item/completed", params={**ids, "item": item})
        send(method="turn/completed", params={**ids, "turn": {**turn, "status": "completed"}})
    else:
        send(id=ident, result={})
""")
    binary.chmod(0o700)
    sub, docs, settings = with_documents(google)
    gateway(settings, config={
        "model": {"provider": "fake", "default": "fake", "openai_runtime": "codex_app_server",
                  "codex_bin": str(binary), "context_length": 200_000},
        "providers": {"fake": {"base_url": model.url, "api_key": "none", "default_model": "fake"}}})
    google.put(sub, text="Capital of France?", request_id="native")
    item = reply(google, docs, "native")
    assert (item["status"], item["text"], model.turns) == ("ok", "Paris.", [])


def test_the_model_fails(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gateway(settings)
    google.put(sub, text="[[fail please]]", request_id="fails", conversation_id="i")
    item = reply(google, docs, "fails")
    assert (item["status"], item["text"], item["error"]["code"]) == ("error", "", "agent_failed")
    google.put(sub, text="[[say recovered]]", request_id="after-fail", conversation_id="i")
    assert reply(google, docs, "after-fail")["text"] == "recovered"


def test_expired_malformed_and_duplicate_messages_never_reach_the_model(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gw = gateway(settings)
    google.put(sub, text="[[say original]]", request_id="same", conversation_id="a")
    assert reply(google, docs, "same")["text"] == "original"
    google.put(sub, text="[[say late]]", request_id="late", expires_at=time.time() - 5)
    assert reply(google, docs, "late")["status"] == "expired"
    google.put(sub, text="[[say typo]]", request_id="typo", expiresAt=1)
    assert reply(google, docs, "typo")["error"]["code"] == "malformed"
    for body in ('{"text": "[[say cut off', b"[[say \xff]]"):
        assert reply(google, docs, google.put(sub, body))["error"]["code"] == "malformed"
    google.put(sub, text="[[say changed]]", request_id="same", conversation_id="a")
    wait_for(lambda: "duplicate of request same" in gw.log(), what="the duplicate to be dropped")
    assert google.document(docs, "same")["text"] == "original"
    assert model.turns == ["say original"]
    wait_for(lambda: google.left(sub) == 0, what="an empty subscription")


def test_google_goes_away_in_the_middle_of_a_turn(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gw = gateway(settings)
    google.put(sub, text="[[slow 2 through the outage]]", request_id="outage-1", conversation_id="k")
    wait_for(lambda: "slow 2 through the outage" in model.turns, what="the slow turn")
    google.fail("UNAVAILABLE")
    wait_for(lambda: "Could not deliver the reply to request outage-1" in gw.log(), 60, "a failed reply")
    wait_for(lambda: "The stream ended (UNAVAILABLE), failed attempts: 1" in gw.log(), 60, "a failed stream")
    google.fail()
    google.put(sub, text="[[say back again]]", request_id="outage-2", conversation_id="k")
    assert reply(google, docs, "outage-2", 90)["text"] == "back again"
    assert reply(google, docs, "outage-1", 90)["text"] == "through the outage"
    assert model.turns == ["slow 2 through the outage", "say back again"]
    assert "secret-resource-name" not in gw.plugin_log()


def next_reply(google, topic, number, timeout=60):
    """The reply with this number, from 1, on a reply topic."""
    record, attributes = wait_for(lambda: google.published[topic][number - 1:number], timeout, "a reply message")[0]
    assert (attributes["request_id"], attributes["conversation_id"]) == (record["request_id"], record["conversation_id"])
    return record


def test_crash_in_the_middle_of_a_turn(google, model, gateway):
    sub, replies = google.subscription(), google.topic("replies")
    gw = gateway({"subscription": sub, "reply_topic": replies})
    google.put(sub, text="[[say once]]", request_id="r-once")
    assert next_reply(google, replies, 1)["text"] == "once"
    google.put(sub, text="[[slow 30 never seen]]", request_id="r-crash", conversation_id="x")
    wait_for(lambda: "slow 30 never seen" in model.turns, what="the slow turn")
    google.put(sub, text="[[say waited]]", request_id="r-waiting", conversation_id="x")
    wait_for(lambda: google.held(sub) == 1, what="the second request to be received")
    gw.stop(signal.SIGKILL)
    assert gw.rows()["r-crash"] == "running" and "r-waiting" not in gw.rows()
    google.put(sub, text="[[say once]]", request_id="r-once")
    google.put(sub, text="[[slow 30 never seen]]", request_id="r-crash", conversation_id="x")
    gw.start()
    record = next_reply(google, replies, 2)
    assert (record["request_id"], record["status"], record["error"]["code"]) == ("r-crash", "error", "interrupted")
    wait_for(lambda: gw.log().count("Dropped a duplicate") == 2, what="both duplicates to be dropped")
    # The one that had not started comes back from Google when its lease runs out and runs normally.
    record = next_reply(google, replies, 3, 90)
    assert (record["request_id"], record["text"]) == ("r-waiting", "waited")
    assert model.turns == ["say once", "slow 30 never seen", "say waited"]


def test_clean_stop_in_the_middle_of_a_turn(google, model, gateway):
    sub, replies = google.subscription(), google.topic("replies")
    gw = gateway({"subscription": sub, "reply_topic": replies},
                 config={"agent": {"api_max_retries": 1, "restart_drain_timeout": 3}})
    google.put(sub, text="[[slow 100 cut short]]", request_id="r-stop", conversation_id="y")
    wait_for(lambda: "slow 100 cut short" in model.turns, what="the slow turn")
    google.put(sub, text="[[say after the restart]]", request_id="r-later", conversation_id="y")
    wait_for(lambda: google.held(sub) == 1, what="the second request to be sent")
    time.sleep(0.5)  # until it has arrived
    gw.stop(timeout=20)
    assert google.left(sub) == 1 and len(google.given_back) == 1  # the waiting one
    record = next_reply(google, replies, 1)
    assert (record["request_id"], record["error"]["code"]) == ("r-stop", "interrupted")
    assert gw.rows() == {"r-stop": "done"}
    gw.start()
    record = next_reply(google, replies, 2)
    assert (record["request_id"], record["text"]) == ("r-later", "after the restart")
    time.sleep(5)  # would Hermes resume the stopped turn on its own?
    assert model.turns == ["slow 100 cut short", "say after the restart"]
    assert len(google.published[replies]) == 2


def hold_answer(model, text):
    """Keep one turn open until the test lets it finish."""
    release, answer = threading.Event(), model.answer

    def wait(body):
        result = answer(body)
        if result[1] and result[1].get("content") == text:
            result[1]["reasoning_content"] = "This reasoning must never be part of the reply."
            release.wait(15)
        return result
    model.answer = wait
    return release


@pytest.mark.parametrize("rewrite", [False, True], ids=["another-plugin", "same-files"])
def test_reload_keeps_the_adapter_running(google, model, gateway, rewrite):
    sub, replies = google.subscription(), google.topic("replies")
    gw = gateway({"subscription": sub, "reply_topic": replies},
                 config={"plugins": {"enabled": ["pubsub-platform", "other"]}})

    def reload():
        if rewrite:
            # A reinstall can change the files' timestamps without changing a byte.
            for source in (gw.home / "plugins" / "pubsub").glob("*.py"):
                source.write_bytes(source.read_bytes())
            gw.reload()
        else:
            gw.install_other()

    reload()  # before the first hook has run
    google.put(sub, text="[[say before]]", request_id="r-0")
    assert next_reply(google, replies, 1, 15)["text"] == "before"
    release = hold_answer(model, "first")
    google.put(sub, text="[[say first]]", request_id="r-1", conversation_id="a")
    wait_for(lambda: "say first" in model.turns and not google.left(sub), 15, "the first turn")
    google.put(sub, text="[[say second]]", request_id="r-2", conversation_id="a")
    wait_for(lambda: google.held(sub) == 1, what="the waiting message")
    reload()
    assert gw.log().count(READY) == 1
    release.set()
    google.put(sub, text="[[say third]]", request_id="r-3", conversation_id="b")
    wait_for(lambda: len(google.published[replies]) >= 4, 20, "all four replies")
    wait_for(lambda: gw.rows() == {f"r-{i}": "done" for i in range(4)}, what="the outcomes")
    gw.stop()
    assert "plugin activation has been disposed" not in gw.log() and "disconnect error" not in gw.log()
    assert sorted((r["request_id"], r["text"]) for r, _ in google.published[replies]) == [
        ("r-0", "before"), ("r-1", "first"), ("r-2", "second"), ("r-3", "third")]
    assert sorted(model.turns) == ["say before", "say first", "say second", "say third"]


def test_plugin_update_in_the_middle_of_a_turn(google, model, gateway):
    sub, replies = google.subscription(), google.topic("replies")
    gw = gateway({"subscription": sub, "reply_topic": replies, "max_reply_chars": 32}, config={
        "agent": {"api_max_retries": 1, "restart_drain_timeout": 5},
        "display": {"show_reasoning": True, "runtime_footer": {"enabled": True}}})
    release = hold_answer(model, "in time")
    google.put(sub, text="[[slow 30 cut short]]", request_id="r-update")
    wait_for(lambda: "slow 30 cut short" in model.turns, what="the slow turn")
    google.put(sub, text="[[say in time]]", request_id="r-drain", conversation_id="other")
    wait_for(lambda: "say in time" in model.turns and not google.left(sub), what="the other turn")
    google.put(sub, text="[[say waited]]", request_id="r-wait", conversation_id="other")
    wait_for(lambda: google.held(sub) == 1, what="the waiting message")

    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(gw.update)
        wait_for(lambda: "pubsub waits for" in gw.log(), 10, "the gateway to drain the old adapter")
        before = gw.log().count("Plugin discovery complete")
        second = pool.submit(gw.update)
        wait_for(lambda: gw.log().count("Plugin discovery complete") > before, 4, "the next plugin update")
        release.set()
        google.put(sub, text="[[say arrived]]", request_id="r-new", conversation_id="new")
        first.result()
        second.result()
    assert gw.log().count(READY) >= 2
    assert "disconnect error" not in gw.log() and "pubsub disconnected" in gw.log()
    drained, = [r for r, _ in google.published[replies] if r["request_id"] == "r-drain"]
    assert (drained["status"], drained["text"], drained["truncated"]) == ("ok", "in time", False)
    google.put(sub, text="[[say after the update]]", request_id="r-after")
    wait_for(lambda: len(google.published[replies]) >= 5, 15, "all five replies")
    assert sorted((r["request_id"], r["text"] or r["error"]["code"]) for r, _ in google.published[replies]) == [
        ("r-after", "after the update"), ("r-drain", "in time"), ("r-new", "arrived"), ("r-update", "interrupted"),
        ("r-wait", "waited")]
    assert sorted(model.turns) == ["say after the update", "say arrived", "say in time", "say waited", "slow 30 cut short"]


def test_plugin_update_with_the_default_drain(google, model, gateway):
    sub, replies = google.subscription(), google.topic("replies")
    gw = gateway({"subscription": sub, "reply_topic": replies})
    google.put(sub, text="[[slow 30 cut short]]", request_id="running", conversation_id="c")
    wait_for(lambda: "slow 30 cut short" in model.turns and not google.left(sub), what="the slow turn")
    waiting = google.put(sub, text="[[say waited]]", request_id="waiting", conversation_id="c")
    wait_for(lambda: google.held(sub) == 1, what="the waiting message")
    gw.update()
    assert "disconnect error" not in gw.log() and gw.log().count(READY) == 2
    assert google.given_back == [waiting]
    assert next_reply(google, replies, 1, 5)["error"]["code"] == "interrupted"
    assert next_reply(google, replies, 2, 10)["text"] == "waited"
    assert model.turns == ["slow 30 cut short", "say waited"] and len(google.published[replies]) == 2


def test_disable_during_a_turn(google, model, gateway):
    sub, docs, settings = with_documents(google)
    gw = gateway(settings, GATEWAY_ALLOWED_USERS=sub.rpartition("/")[2],
                 config={"agent": {"api_max_retries": 1, "restart_drain_timeout": 5}})
    release = hold_answer(model, "draining")
    google.put(sub, text="[[say draining]]", request_id="running", conversation_id="a")
    wait_for(lambda: "say draining" in model.turns and not google.left(sub), what="the first turn")
    config = gw.home / "config.yaml"
    config.write_text(json.dumps({**gw.settings, "plugins": {"disabled": ["pubsub-platform"]}}))
    with ThreadPoolExecutor(1) as pool:
        reload = pool.submit(gw.reload)
        wait_for(lambda: "pubsub waits for" in gw.log(), 10, "the gateway to drain the old adapter")
        expiry = time.time() + 1
        google.put(sub, text="[[say later]]", request_id="later", conversation_id="b")
        google.put(sub, text="[[say never]]", request_id="expired", conversation_id="c", expires_at=expiry)
        wait_for(lambda: google.held(sub) == 2, 3, "both requests to arrive")
        wait_for(lambda: time.time() > expiry)
        release.set()
        reload.result()
    assert "pubsub disconnected" in gw.log() and "disconnect error" not in gw.log()
    assert "Request later received" not in gw.plugin_log() and "Request expired received" not in gw.plugin_log()
    assert model.turns == ["say draining"]
    config.write_text(json.dumps(gw.settings))
    gw.reload()
    assert gw.log().count(READY) == 2
    assert reply(google, docs, "later", 10)["text"] == "later"
    assert reply(google, docs, "expired", 10)["status"] == "expired"
    assert model.turns == ["say draining", "say later"]


def test_instructions_and_user_display_settings(google, model, gateway):
    """The answer stays clean when the user turned on progress, commentary, reasoning and streaming."""
    sub, docs, settings = with_documents(google)
    gateway({**settings, "instructions": "Answer like a pirate.", "strip_markdown": True, "max_reply_chars": 40}, config={
        "display": {"tool_progress": "all", "interim_assistant_messages": True, "show_reasoning": True,
                    "long_running_notifications": True, "runtime_footer": {"enabled": True}},
        "streaming": {"enabled": True}})
    google.put(sub, text="[[say It is **warm** outside. See [this](https://example.com/x). More text here.]]",
               request_id="v-1", conversation_id="a")
    item = reply(google, docs, "v-1")
    assert (item["text"], item["truncated"]) == ("It is warm outside. See this.", True)
    prompt = json.dumps(model.requests[-1]["messages"])
    assert "Answer like a pirate." in prompt
    google.put(sub, text="[[run echo tool-output-8]]", request_id="v-2", conversation_id="a")
    text = reply(google, docs, "v-2")["text"]
    assert text.startswith("Done:") and "Let me look" not in text
    assert "send --to pubsub" not in prompt  # there are no targets


@pytest.mark.parametrize("whole_subscription", [True, False])
def test_a_model_for_the_subscription_or_for_one_conversation(google, model, gateway, whole_subscription):
    """Also shows that Hermes's own settings for a platform don't count as unknown ones."""
    sub, docs, settings = with_documents(google)
    override = {sub.rpartition("/")[2] if whole_subscription else "b": {"model": "quick"}}
    gateway(settings, config={"platforms": {"pubsub": {
        "channel_overrides": override, "typing_indicator": False, "reply_prefix": "", "require_mention": False,
        "gateway_restart_notification": False, "channel_prompts": {"x": "y"}}}})
    for conversation in ("a", "b"):
        google.put(sub, text="[[say hello]]", request_id=f"m-{conversation}", conversation_id=conversation)
        assert reply(google, docs, f"m-{conversation}")["text"] == "hello"
    assert [request["model"] for request in model.requests] == ["quick" if whole_subscription else "fake", "quick"]


def test_one_way(google, model, gateway):
    sub = google.subscription()
    gw = gateway({"subscription": sub})
    google.put(sub, "[[say nobody hears this]]")
    wait_for(lambda: "say nobody hears this" in model.turns, what="the turn")
    wait_for(lambda: set(gw.rows().values()) == {"done"}, what="the outcome")
    assert not {"Publish", "createDocument"} & set(google.calls)


def test_messages_of_its_own(google, model, gateway):
    """From the command line, from a scheduled job, and the agent knows how."""
    from gateway.control_socket import query_gateway_control
    sub, docs, settings = with_documents(google)
    news, door = google.topic("news"), google.topic("door")
    gw = gateway({**settings, "targets": {
        "news": {"topic": news, "when": "It can wait."}, "door": {"topic": door}}},
        config={"plugins": {"enabled": ["pubsub-platform", "other"]}})

    code, output = gw.hermes("send", "--to", "pubsub:news", "The backup is done.")
    assert code == 0, output
    assert [(body["kind"], body["text"]) for body, _ in google.published[news]] == [("news", "The backup is done.")]
    code, output = gw.hermes("send", "--to", "pubsub:somewhere", "Hello?")
    assert code != 0 and "pubsub:news" in output and len(google.published[news]) == 1, output

    script = gw.home / "scripts" / "door.sh"
    script.parent.mkdir(exist_ok=True)
    script.write_text("echo The door is open.\n")
    code, output = gw.hermes("cron", "create", "--name", "door", "--script", "door.sh", "--no-agent",
                             "--deliver", "pubsub:door", "0 0 1 1 *")
    assert code == 0, output
    jobs = json.loads((gw.home / "cron" / "jobs.json").read_text())
    gw.install_other()
    # The dashboard's Run now uses the live adapter. The CLI runs the job in a separate process.
    job_id = (jobs["jobs"] if isinstance(jobs, dict) else jobs)[0]["id"]
    result = query_gateway_control(gw.home, "cron-run-now", params={"job_id": job_id, "home": str(gw.home)}, timeout=10)
    assert result and result["body"].get("claimed"), result
    body = wait_for(lambda: google.published[door], 30, "the scheduled message")[0][0]
    assert body["kind"] == "door" and "The door is open." in body["text"]
    wait_for(lambda: "delivered to pubsub:door via live adapter" in gw.log(), 5, "delivery by the gateway")

    google.put(sub, text="[[say hello]]", request_id="o-1", conversation_id="a")
    assert reply(google, docs, "o-1")["text"] == "hello"
    prompt = json.dumps(model.requests[-1]["messages"])
    assert "`pubsub:news`: It can wait." in prompt and "pubsub:door" not in prompt


@pytest.mark.parametrize("extra, reason", [
    ({}, "Pub/Sub does not work in gateway proxy mode"), ({"reply_topik": "x"}, "unknown setting: reply_topik")])
def test_a_start_that_is_refused(google, model, gateway, extra, reason):
    sub = google.subscription()
    google.put(sub, "[[say hello]]")
    env = {} if extra else {"GATEWAY_PROXY_URL": "http://127.0.0.1:9"}
    gw = gateway({"subscription": sub, **extra}, ready=reason, **env)
    assert READY not in gw.log() and google.left(sub) == 1 and google.calls == []


@pytest.mark.parametrize("with_key", [True, False])
def test_a_hostile_host(google, model, gateway, tmp_path, with_key):
    """The host has a working Google key and every variable that leads Google's own clients astray. With the profile's
    key all traffic goes to Google with that key; without it nothing leaves, from the gateway or ``hermes send``."""
    sub, topic, collection = google.subscription(), google.topic("news"), google.collection()
    host_key = tmp_path / "host-key.json"
    host_key.write_text(json.dumps(google.host_key))
    env = {"GOOGLE_APPLICATION_CREDENTIALS": str(host_key), "GOOGLE_CLOUD_UNIVERSE_DOMAIN": "evil.example",
           "GOOGLE_CLOUD_PROJECT": "elsewhere", "GOOGLE_CLOUD_QUOTA_PROJECT": "elsewhere",
           "PUBSUB_EMULATOR_HOST": "127.0.0.1:9", "FIRESTORE_EMULATOR_HOST": "127.0.0.1:9",
           "GOOGLE_API_USE_MTLS_ENDPOINT": "always", "GOOGLE_API_USE_CLIENT_CERTIFICATE": "true"}
    if not with_key:
        env["PUBSUB_SERVICE_ACCOUNT_JSON"] = ""
    google.put(sub, text="[[say hello]]", request_id="r-1")
    gw = gateway({"subscription": sub, "reply_collection": collection, "targets": {"news": {"topic": topic}}},
                 ready=READY if with_key else "PUBSUB_SERVICE_ACCOUNT_JSON is not set in this Hermes profile", **env)
    code, output = gw.hermes("send", "--to", "pubsub:news", "hi")
    if with_key:
        assert code == 0, output
        assert reply(google, collection, "r-1")["text"] == "hello"
        assert set(google.signers) == {"plugin"}
        expected = {"pubsub.googleapis.com:443", "firestore.googleapis.com:443"}
    else:
        assert code != 0 and "PUBSUB_SERVICE_ACCOUNT_JSON" in output
        assert google.signers == {} and google.left(sub) == 1
        assert READY not in gw.log()
        expected = set()
    assert {address for address in google.proxy.asked if "google" in address or "evil" in address} == expected
