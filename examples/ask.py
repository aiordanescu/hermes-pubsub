#!/usr/bin/env python3
"""Ask a Hermes agent something through Pub/Sub and wait for the answer. Needs only Python 3.11 or later.

    export ASK_TOKEN="$(gcloud auth print-access-token)"
    topic=projects/P/topics/hermes-requests
    python ask.py --topic "$topic" --reply-topic projects/P/topics/hermes-replies "What time is it?"
    python ask.py --topic "$topic" --reply-collection "projects/P/databases/(default)/documents/replies" "What time is it?"

You need permission to publish to the request topic and either to read the Firestore collection or to create, read
and delete a subscription on the reply topic. Pub/Sub Editor covers the Pub/Sub permissions.

It uses the token you hand it and nothing else: no Google login or setting that happens to be on this machine. That is
also why it calls Google's REST API directly. Google's client libraries look for both.
"""

import argparse
import base64
import http.client
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
import uuid
from contextlib import contextmanager
from urllib.parse import quote

PUBSUB = "https://pubsub.googleapis.com/v1/"
FIRESTORE = "https://firestore.googleapis.com/v1/"
CALL_ERRORS = (OSError, http.client.HTTPException, ValueError)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """The token goes to the address above and nowhere else."""

    def redirect_request(self, *_):
        return None


_open = urllib.request.build_opener(_NoRedirect).open


def call(token, method, url, body=None, timeout=30, *, deadline=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(quote(url, safe=":/()"), data, method=method, headers={
        "Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    if deadline is not None:  # check after encoding, just before sending
        timeout = min(timeout, deadline - time.time())
        if timeout <= 0:
            if method == "GET" or url.endswith(":pull"):  # already sent
                raise TimeoutError
            sys.exit("Time ran out. The question was not sent.")
    try:
        with _open(request, timeout=timeout) as response:
            return json.loads(response.read() or b"{}")
    except urllib.error.URLError as exc:
        if getattr(exc, "code", None) == 504 or isinstance(exc.reason, TimeoutError):
            raise TimeoutError("request timed out") from exc
        raise


def send(token, topic, request, deadline=None):
    data = base64.b64encode(json.dumps(request).encode()).decode()
    result = call(token, "POST", f"{PUBSUB}{topic}:publish", {"messages": [{"data": data}]}, deadline=deadline)
    ids = result.get("messageIds") if isinstance(result, dict) else None
    if not isinstance(ids, list) or len(ids) != 1 or not isinstance(ids[0], str) or not ids[0]:
        raise ValueError("missing message ID")


def delete_subscription(token, name):
    try:
        call(token, "DELETE", PUBSUB + name, timeout=10)
    except CALL_ERRORS as exc:
        if isinstance(exc, urllib.error.HTTPError) and exc.code == 404:
            return
        print(f"Could not delete {name} ({exc}). The subscription, if created, expires after a day of inactivity.",
              file=sys.stderr)


@contextmanager
def subscription(token, reply_topic, request_id, deadline):
    """A reply subscription must exist before publishing. Firestore needs none."""
    if not reply_topic:
        yield None
        return
    name = f"{reply_topic.rpartition('/topics/')[0]}/subscriptions/ask-{request_id}"
    mine = PUBSUB + name
    # Google deletes it after a day, the shortest it allows, should we not get to it. It must not keep messages longer.
    try:
        call(token, "PUT", mine, {
            "topic": reply_topic, "filter": f'attributes.request_id = "{request_id}"',
            "expirationPolicy": {"ttl": "86400s"}, "messageRetentionDuration": "600s"}, deadline=deadline)
    except (*CALL_ERRORS, KeyboardInterrupt) as exc:
        if not isinstance(exc, urllib.error.HTTPError) or exc.code >= 500:
            delete_subscription(token, name)  # Google may have created it before we lost the answer
        if isinstance(exc, TimeoutError):
            sys.exit("Setup timed out. The question was not sent.")
        raise
    try:
        yield mine
    finally:
        delete_subscription(token, name)


def plain(value):
    """Firestore's ``{"stringValue": "a"}`` as ``"a"``."""
    (kind, content), = value.items()
    if kind == "mapValue":
        return {name: plain(item) for name, item in content.get("fields", {}).items()}
    return {"integerValue": int, "nullValue": lambda _: None}.get(kind, lambda one: one)(content)


def wait_for_reply(token, mine, collection, request_id, deadline):
    while time.time() < deadline:
        try:
            if mine:
                pulled = call(token, "POST", f"{mine}:pull", {"maxMessages": 1}, deadline=deadline)
                for received in pulled.get("receivedMessages", []):
                    return json.loads(base64.b64decode(received["message"]["data"]))
            else:
                document = call(token, "GET", f"{FIRESTORE}{collection}/{request_id}", deadline=deadline)
                return {name: plain(value) for name, value in document["fields"].items()}
        except urllib.error.HTTPError as exc:
            if exc.code < 500 and exc.code not in (408, 429) and not (collection and exc.code == 404):
                raise
        except (OSError, http.client.HTTPException):
            pass  # a lost connection is safe to retry here
        time.sleep(max(0, min(0.5, deadline - time.time())))
    return None


def ask(token, topic, request, deadline, *, reply_topic=None, collection=None):
    request_id = request["request_id"]
    cancel = {"cancel": request_id, "conversation_id": request["conversation_id"]}
    with subscription(token, reply_topic, request_id, deadline) as mine:
        try:
            try:
                send(token, topic, request, deadline)
            except CALL_ERRORS as exc:
                if isinstance(exc, urllib.error.HTTPError) and 400 <= exc.code < 500:
                    raise  # Google refused the question
                problem = ("Publishing timed out." if isinstance(exc, TimeoutError)
                           else f"Could not confirm publication ({exc}).")
            else:
                reply = wait_for_reply(token, mine, collection, request_id, deadline)
                if reply is not None:
                    return reply
                problem = "No answer in time."
        except KeyboardInterrupt:
            try:
                send(token, topic, cancel)
            except CALL_ERRORS as exc:
                print(f"Could not confirm cancellation ({exc}).", file=sys.stderr)
            raise

    # The question may have arrived even when its confirmation didn't.
    try:
        send(token, topic, cancel)
    except CALL_ERRORS as exc:
        sys.exit(f"{problem} Could not confirm cancellation ({exc}).")
    sys.exit(f"{problem} Sent a cancellation request.")


def main():
    parser = argparse.ArgumentParser(description="Ask a Hermes agent something through Pub/Sub.")
    parser.add_argument("text")
    parser.add_argument("--topic", required=True, help="the request topic, projects/P/topics/T")
    replies = parser.add_mutually_exclusive_group(required=True)
    replies.add_argument("--reply-topic", help="projects/P/topics/T")
    replies.add_argument("--reply-collection", help="projects/P/databases/(default)/documents/COLLECTION")
    parser.add_argument("--conversation", help="ask in this conversation; without it every question starts a new one")
    parser.add_argument("--timeout", type=int, default=120,
                        help="about how many seconds to wait, setup included; cleaning up can take longer")
    options = parser.parse_args()

    token = os.environ.get("ASK_TOKEN", "").strip()
    if not token:
        sys.exit('ASK_TOKEN is not set. For example: export ASK_TOKEN="$(gcloud auth print-access-token)"')
    if not re.fullmatch(r"[!-~]+", token):  # Python's own complaint would quote it
        sys.exit("ASK_TOKEN is not an access token: it has a space, a line break or another odd character in it.")
    request_id, deadline = uuid.uuid4().hex, time.time() + options.timeout
    request = {"text": options.text, "request_id": request_id, "conversation_id": options.conversation or request_id,
               "expires_at": deadline}  # don't start new work after the deadline
    reply = ask(token, options.topic, request, deadline, reply_topic=options.reply_topic, collection=options.reply_collection)
    if reply["status"] != "ok":
        sys.exit(f"{reply['status']}: {reply['error']['message']}")
    print(reply["text"])


if __name__ == "__main__":
    main()
