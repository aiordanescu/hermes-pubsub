#!/usr/bin/env python3
"""Ask a Hermes agent something through Pub/Sub and wait for the answer.

    pip install google-cloud-pubsub
    gcloud auth application-default login
    python ask.py --topic projects/P/topics/hermes-requests --reply-topic projects/P/topics/hermes-replies "What time is it?"
    python ask.py --topic ... --reply-collection "projects/P/databases/(default)/documents/replies" "What time is it?"

This is the caller, so it signs in as you and not as the plugin. It has to be allowed to publish to the topic and, for
the answer, either to create a subscription on the reply topic or to read the Firestore collection.
"""

import argparse
import json
import sys
import time
import uuid

import google.auth
from google.api_core import exceptions
from google.auth.transport.requests import AuthorizedSession
from google.cloud import pubsub_v1


def send(credentials, topic, request):
    with pubsub_v1.PublisherClient(credentials=credentials) as publisher:
        publisher.publish(topic, json.dumps(request).encode()).result(timeout=30)


def ask_through_topic(credentials, topic, reply_topic, request, deadline):
    """With a subscription that gets this one reply and nobody else's. It must exist before the question is sent."""
    name = f"{reply_topic.rpartition('/topics/')[0]}/subscriptions/ask-{request['request_id']}"
    with pubsub_v1.SubscriberClient(credentials=credentials) as subscriber:
        subscriber.create_subscription(request={
            "name": name, "topic": reply_topic, "filter": f'attributes.request_id = "{request["request_id"]}"',
            "expiration_policy": {"ttl": {"seconds": 86_400}}})
        try:
            send(credentials, topic, request)
            while time.time() < deadline:
                try:
                    pulled = subscriber.pull(subscription=name, max_messages=1, timeout=min(30, deadline - time.time()))
                except (exceptions.DeadlineExceeded, exceptions.ServiceUnavailable):
                    continue
                for received in pulled.received_messages:
                    return json.loads(received.message.data)
        finally:
            subscriber.delete_subscription(subscription=name)
    return None


def plain(value):
    """Firestore's ``{"stringValue": "a"}`` as ``"a"``."""
    (kind, content), = value.items()
    if kind == "mapValue":
        return {name: plain(item) for name, item in content.get("fields", {}).items()}
    return {"integerValue": int, "nullValue": lambda _: None}.get(kind, lambda one: one)(content)


def ask_through_firestore(credentials, topic, collection, request, deadline):
    send(credentials, topic, request)
    session = AuthorizedSession(credentials)
    while time.time() < deadline:
        response = session.get(f"https://firestore.googleapis.com/v1/{collection}/{request['request_id']}", timeout=30)
        if response.status_code == 200:
            return {name: plain(value) for name, value in response.json()["fields"].items()}
        if response.status_code != 404:
            response.raise_for_status()
        time.sleep(0.5)
    return None


def main():
    parser = argparse.ArgumentParser(description="Ask a Hermes agent something through Pub/Sub.")
    parser.add_argument("text")
    parser.add_argument("--topic", required=True, help="the request topic, projects/P/topics/T")
    replies = parser.add_mutually_exclusive_group(required=True)
    replies.add_argument("--reply-topic", help="projects/P/topics/T")
    replies.add_argument("--reply-collection", help="projects/P/databases/(default)/documents/COLLECTION")
    parser.add_argument("--conversation", help="ask in this conversation; without it every question starts a new one")
    parser.add_argument("--timeout", type=int, default=120, help="seconds to wait")
    options = parser.parse_args()

    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    request_id, deadline = uuid.uuid4().hex, time.time() + options.timeout
    request = {"text": options.text, "request_id": request_id, "conversation_id": options.conversation or request_id,
               "expires_at": deadline}  # no work begins after we stopped waiting
    if options.reply_topic:
        reply = ask_through_topic(credentials, options.topic, options.reply_topic, request, deadline)
    else:
        reply = ask_through_firestore(credentials, options.topic, options.reply_collection, request, deadline)
    if reply is None:
        send(credentials, options.topic, {"cancel": request_id, "conversation_id": request["conversation_id"]})
        sys.exit("No answer in time. The request was cancelled.")
    if reply["status"] != "ok":
        sys.exit(f"{reply['status']}: {reply['error']['message']}")
    print(reply["text"])


if __name__ == "__main__":
    main()
