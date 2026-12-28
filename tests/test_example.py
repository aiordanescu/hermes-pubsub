"""examples/ask.py: it goes to Google's own addresses with the token it was given, whatever else is on the machine.

Needs neither Hermes nor Google. test_emulator.py has the same example against Google's emulator."""

import base64
import http.client
import json
import sys
import urllib.error

import pytest

from conftest import ROOT

sys.path.insert(0, str(ROOT / "examples"))
import ask

TOPIC, REPLIES = "projects/p/topics/requests", "projects/p/topics/replies"
COLLECTION = "projects/p/databases/(default)/documents/replies"
PUBLISHED = {"messageIds": ["1"]}
REPLY_MODES = [("--reply-topic", REPLIES), ("--reply-collection", COLLECTION)]


class Google:
    """Stands in for urllib's opener and writes down what is sent."""

    def __init__(self):
        self.calls, self.answers = [], {}

    def __call__(self, request, timeout):
        assert timeout > 0
        self.calls.append((request.get_method(), request.full_url, json.loads(request.data) if request.data else None))
        assert request.get_header("Authorization") == "Bearer my-token"
        name = request.full_url.rpartition(":")[2] if request.get_method() == "POST" else request.get_method()
        answers = self.answers.get(name) or [PUBLISHED if name == "publish" else {}]
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if isinstance(answer, BaseException):
            raise answer
        return Response(answer)

    def sent(self):
        return [json.loads(base64.b64decode(body["messages"][0]["data"])) for _, url, body in self.calls
                if url.endswith(":publish")]


class Response:
    def __init__(self, body):
        self._body = body

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def read(self):
        return self._body if isinstance(self._body, bytes) else json.dumps(self._body).encode()


def refusal(code):
    return urllib.error.HTTPError("https://x", code, "no", {}, None)


@pytest.fixture
def google(monkeypatch, tmp_path):
    """A host with logins and addresses of its own, none of which may be used."""
    (tmp_path / ".netrc").write_text("default login host password host-password\n")
    (tmp_path / "key.json").write_text(json.dumps({"type": "authorized_user", "refresh_token": "host"}))
    for name, value in {
            "HOME": str(tmp_path), "GOOGLE_APPLICATION_CREDENTIALS": str(tmp_path / "key.json"),
            "GOOGLE_CLOUD_PROJECT": "elsewhere", "GOOGLE_CLOUD_UNIVERSE_DOMAIN": "planted.invalid",
            "PUBSUB_EMULATOR_HOST": "127.0.0.1:9", "FIRESTORE_EMULATOR_HOST": "127.0.0.1:9",
            "ASK_TOKEN": "my-token"}.items():
        monkeypatch.setenv(name, value)
    fake = Google()
    monkeypatch.setattr(ask, "_open", fake)
    monkeypatch.setattr(ask.time, "sleep", lambda _: None)
    return fake


def run(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["ask.py", "--topic", TOPIC, *args, "What time is it?"])
    ask.main()


def test_through_a_topic(google, monkeypatch, capsys):
    data = base64.b64encode(json.dumps({"status": "ok", "text": "Noon. \u2600"}).encode()).decode()
    google.answers["pull"] = [TimeoutError(), urllib.error.URLError(TimeoutError()), refusal(504), {},
                              {"receivedMessages": [{"message": {"data": data}}]}]
    run(monkeypatch, "--reply-topic", REPLIES)
    assert capsys.readouterr().out == "Noon. \u2600\n"
    request, = google.sent()
    mine = f"https://pubsub.googleapis.com/v1/projects/p/subscriptions/ask-{request['request_id']}"
    assert [call[:2] for call in google.calls] == [
        ("PUT", mine), ("POST", f"https://pubsub.googleapis.com/v1/{TOPIC}:publish"), *[("POST", f"{mine}:pull")] * 5,
        ("DELETE", mine)]
    assert google.calls[0][2]["expirationPolicy"] == {"ttl": "86400s"}
    assert google.calls[0][2]["messageRetentionDuration"] == "600s"
    assert google.calls[0][2]["filter"] == f'attributes.request_id = "{request["request_id"]}"'
    assert request["text"] == "What time is it?" and request["conversation_id"] == request["request_id"]


def test_through_firestore(google, monkeypatch, capsys):
    fields = {"status": {"stringValue": "ok"}, "text": {"stringValue": "Noon."}, "error": {"nullValue": None}}
    google.answers["GET"] = [refusal(404), TimeoutError(), {"fields": fields}]
    run(monkeypatch, "--reply-collection", COLLECTION)
    assert capsys.readouterr().out == "Noon.\n"
    assert {url for method, url, _ in google.calls if method == "GET"} == {
        f"https://firestore.googleapis.com/v1/{COLLECTION}/{google.sent()[0]['request_id']}"}


@pytest.fixture
def clock(google, monkeypatch):
    """How long each call takes, and how long the caller allowed it."""
    now, takes, limits = [1000.0], {}, []

    def timed(request, timeout):
        limits.append(timeout)
        now[0] += takes.get(request.get_method(), 0)
        return google(request, timeout)

    monkeypatch.setattr(ask, "_open", timed)
    monkeypatch.setattr(ask.time, "time", lambda: now[0])
    return takes, limits


@pytest.mark.parametrize("reply", REPLY_MODES)
def test_no_time_to_start(google, monkeypatch, clock, reply):
    with pytest.raises(SystemExit, match="not sent"):
        run(monkeypatch, *reply, "--timeout", "0")
    assert google.calls == []


def test_setup_takes_all_the_time(google, monkeypatch, clock):
    takes, limits = clock
    takes["PUT"] = 1
    with pytest.raises(SystemExit, match="not sent"):
        run(monkeypatch, "--reply-topic", REPLIES, "--timeout", "1")
    assert limits[0] == 1 and [method for method, *_ in google.calls] == ["PUT", "DELETE"]


@pytest.mark.parametrize("problem, cleanup", [
    (TimeoutError(), {}), (urllib.error.URLError(TimeoutError()), refusal(404)), (refusal(504), refusal(503))],
    ids=["created", "missing", "unknown"])
def test_setup_times_out_but_may_have_worked(google, monkeypatch, capsys, clock, problem, cleanup):
    takes, limits = clock
    takes["PUT"] = 1
    google.answers.update(PUT=[problem], DELETE=[cleanup])
    with pytest.raises(SystemExit, match="not sent"):
        run(monkeypatch, "--reply-topic", REPLIES, "--timeout", "1")
    assert limits[0] == 1 and [method for method, *_ in google.calls] == ["PUT", "DELETE"]
    assert google.calls[0][1] == google.calls[1][1]
    warning = capsys.readouterr().err
    if getattr(cleanup, "code", 0) == 503:
        assert "if created" in warning
    else:
        assert not warning


@pytest.mark.parametrize("reply, problem", [
    (("--reply-topic", REPLIES), urllib.error.URLError(TimeoutError())), (("--reply-collection", COLLECTION), refusal(504))],
    ids=["topic", "firestore"])
def test_publish_times_out_but_may_have_worked(google, monkeypatch, clock, reply, problem):
    takes, limits = clock
    takes["PUT"] = 0.75
    google.answers["publish"] = [problem, PUBLISHED]
    with pytest.raises(SystemExit, match="Publishing timed out.*cancellation"):
        run(monkeypatch, *reply, "--timeout", "1")
    question, cancel = google.sent()
    assert cancel["cancel"] == question["request_id"]
    if reply[0] == "--reply-topic":
        assert limits[:2] == [1, 0.25] and google.calls[-2][0] == "DELETE"
    else:
        assert limits[0] == 1


@pytest.mark.parametrize("reply", REPLY_MODES)
@pytest.mark.parametrize("problem", [
    urllib.error.URLError("connection lost"), http.client.IncompleteRead(b""), refusal(500), refusal(503),
    b'{"messageIds":', {}, {"messageIds": []}], ids=["lost", "incomplete", "500", "503", "broken", "missing", "empty"])
def test_uncertain_publish_cancels_without_sending_twice(google, monkeypatch, clock, reply, problem):
    takes, _ = clock
    takes["POST"] = 1
    google.answers["publish"] = [problem, PUBLISHED]
    with pytest.raises(SystemExit, match="Could not confirm.*Sent a cancellation"):
        run(monkeypatch, *reply, "--conversation", "chat", "--timeout", "1")
    question, cancel = google.sent()
    assert cancel == {"cancel": question["request_id"], "conversation_id": "chat"}
    assert not any(method == "GET" or url.endswith(":pull") for method, url, _ in google.calls)


@pytest.mark.parametrize("result", [PUBLISHED, refusal(503)], ids=["cancelled", "uncertain"])
def test_interrupt_during_publish_cancels_then_propagates(google, monkeypatch, result):
    interrupt = KeyboardInterrupt()
    google.answers["publish"] = [interrupt, result]
    with pytest.raises(KeyboardInterrupt) as stopped:
        run(monkeypatch, "--reply-topic", REPLIES, "--conversation", "chat")
    assert stopped.value is interrupt
    question, cancel = google.sent()
    assert cancel == {"cancel": question["request_id"], "conversation_id": "chat"}
    assert [method for method, _, _ in google.calls].count("DELETE") == 1


@pytest.mark.parametrize("reply", REPLY_MODES)
def test_interrupt_while_waiting_cancels_then_propagates(google, monkeypatch, reply):
    interrupt = KeyboardInterrupt()
    google.answers["pull" if reply[1] == REPLIES else "GET"] = [interrupt]
    with pytest.raises(KeyboardInterrupt) as stopped:
        run(monkeypatch, *reply, "--conversation", "chat")
    assert stopped.value is interrupt
    question, cancel = google.sent()
    assert cancel == {"cancel": question["request_id"], "conversation_id": "chat"}
    assert [method for method, _, _ in google.calls].count("DELETE") == int(reply[1] == REPLIES)


@pytest.mark.parametrize("reply", REPLY_MODES)
@pytest.mark.parametrize("code", [403, 408, 429])
def test_refused_publish_never_cancels(google, monkeypatch, reply, code):
    google.answers["publish"] = [refusal(code)]
    with pytest.raises(urllib.error.HTTPError) as stopped:
        run(monkeypatch, *reply)
    assert stopped.value.code == code and len(google.sent()) == 1


@pytest.mark.parametrize("reply", REPLY_MODES)
def test_a_failed_cancellation_reports_both_problems(google, monkeypatch, reply):
    google.answers["publish"] = [refusal(502), refusal(403)]
    with pytest.raises(SystemExit, match="502.*cancellation.*403"):
        run(monkeypatch, *reply)
    question, cancel = google.sent()
    assert cancel["cancel"] == question["request_id"]


@pytest.mark.parametrize("reply", REPLY_MODES)
def test_a_temporary_failure_while_waiting_pauses_then_tries_again(google, monkeypatch, capsys, reply):
    pauses = []
    monkeypatch.setattr(ask.time, "sleep", pauses.append)
    failures = [ConnectionResetError(), urllib.error.URLError("offline"), http.client.IncompleteRead(b""),
                refusal(408), refusal(429), refusal(500), refusal(502), refusal(503), refusal(599)]
    data = base64.b64encode(b'{"status": "ok", "text": "Noon."}').decode()
    google.answers["pull"] = [*failures, {"receivedMessages": [{"message": {"data": data}}]}]
    google.answers["GET"] = [*failures, {"fields": {"status": {"stringValue": "ok"}, "text": {"stringValue": "Noon."}}}]
    run(monkeypatch, *reply)
    assert capsys.readouterr().out == "Noon.\n"
    assert len(google.sent()) == 1 and pauses == [0.5] * len(failures)


def test_no_answer_in_time_cancels(google, monkeypatch, clock):
    takes, limits = clock
    takes.update(PUT=0.75, POST=0.25)
    google.answers["DELETE"] = [refusal(503)]  # doesn't get in the way of the cancel
    with pytest.raises(SystemExit, match="cancellation"):
        run(monkeypatch, "--reply-topic", REPLIES, "--timeout", "1")
    assert limits[:2] == [1, 0.25]
    question, cancel = google.sent()
    assert cancel == {"cancel": question["request_id"], "conversation_id": question["conversation_id"]}
    assert google.calls[-2][0] == "DELETE"


@pytest.mark.parametrize("problem", [
    refusal(403), TimeoutError(), http.client.IncompleteRead(b""), json.JSONDecodeError("no", "", 0)],
    ids=lambda one: type(one).__name__)
def test_an_answer_counts_also_when_the_cleanup_fails(google, monkeypatch, capsys, problem):
    data = base64.b64encode(b'{"status": "ok", "text": "Noon."}').decode()
    google.answers.update(pull=[{"receivedMessages": [{"message": {"data": data}}]}], DELETE=[problem])
    run(monkeypatch, "--reply-topic", REPLIES)
    out, err = capsys.readouterr()
    assert out == "Noon.\n" and "Could not delete projects/p/subscriptions/ask-" in err and "my-token" not in err


@pytest.mark.parametrize("reply, name, nothing", [
    (["--reply-topic", REPLIES], ":pull", refusal(504)), (["--reply-topic", REPLIES], ":pull", {}),
    (["--reply-collection", COLLECTION], "/replies/", refusal(404)),
    (["--reply-collection", COLLECTION], "/replies/", refusal(504)),
    (["--reply-topic", REPLIES], ":pull", ConnectionResetError()),
    (["--reply-collection", COLLECTION], "/replies/", refusal(429))],
    ids=["topic-504", "empty", "404", "firestore-504", "lost", "throttled"])
def test_nothing_waits_past_the_deadline(google, monkeypatch, reply, name, nothing):
    """Each look takes 0.05 s to prepare and up to 0.25 s to find nothing."""
    now, waits = [1000.0], []
    quote = ask.quote

    def prepare(url, safe):
        if name in url:
            now[0] += 0.05
        return quote(url, safe=safe)

    def look(request, timeout):
        if name in request.full_url:
            waits.append(now[0] + timeout)
            now[0] += min(0.25, timeout)
        return google(request, timeout)

    def sleep(seconds):
        if seconds:
            waits.append(now[0] + seconds)
            now[0] += seconds
    monkeypatch.setattr(ask, "quote", prepare)
    monkeypatch.setattr(ask, "_open", look)
    monkeypatch.setattr(ask.time, "time", lambda: now[0])
    monkeypatch.setattr(ask.time, "sleep", sleep)
    google.answers.update(GET=[nothing], pull=[nothing])
    with pytest.raises(SystemExit, match="No answer in time.*cancellation"):
        run(monkeypatch, *reply, "--timeout", "1")
    assert len(waits) == 3 and max(waits) <= 1001


@pytest.mark.parametrize("stage, problem", [("PUT", KeyboardInterrupt()), ("publish", refusal(403))],
                         ids=["interrupted-setup", "publish-denied"])
def test_an_error_leaves_no_subscription(google, monkeypatch, stage, problem):
    google.answers[stage] = [problem]
    google.answers["DELETE"] = [refusal(503)]
    with pytest.raises(type(problem)) as stopped:
        run(monkeypatch, "--reply-topic", REPLIES)
    assert stopped.value is problem and google.calls[-1][0] == "DELETE"


@pytest.mark.parametrize("token", [None, "", " "])
def test_nothing_happens_without_a_token(google, monkeypatch, token):
    monkeypatch.delenv("ASK_TOKEN") if token is None else monkeypatch.setenv("ASK_TOKEN", token)
    with pytest.raises(SystemExit, match="ASK_TOKEN is not set"):
        run(monkeypatch, "--reply-topic", REPLIES)
    assert google.calls == []


def test_a_broken_token_is_not_repeated(google, monkeypatch):
    monkeypatch.setenv("ASK_TOKEN", "hunter2\nhunter3")
    with pytest.raises(SystemExit) as stopped:
        run(monkeypatch, "--reply-topic", REPLIES)
    assert "hunter" not in str(stopped.value) and google.calls == []


def test_a_redirect_does_not_get_the_token():
    from http.server import BaseHTTPRequestHandler, HTTPServer
    import threading
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.path)
            self.send_response(302)
            self.send_header("Location", "/elsewhere")
            self.end_headers()

        def log_message(self, *_):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with pytest.raises(urllib.error.HTTPError):
            ask.call("my-token", "GET", f"http://127.0.0.1:{server.server_port}/first")
    finally:
        server.shutdown()
    assert seen == ["/first"]
