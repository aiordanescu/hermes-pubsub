"""Google, reached with the profile's own key at the plugin's chosen endpoints.

Only Google's message types go on our gRPC channel. Google's clients let the host change the address and even turn off
authentication with PUBSUB_EMULATOR_HOST. Some versions of Google's credentials also make a separate IAM request in a
background thread, which can use the host's login or client certificate. So we use google-auth only to sign a short-lived
token for each service (https://google.aip.dev/auth/4111). Neither service needs a call to a token server.

Importing google.pubsub_v1 can still make google.auth.iam read gcloud's certificate_config.json (normally
~/.config/gcloud/certificate_config.json, or a path such as the one in GOOGLE_API_CERTIFICATE_CONFIG) to choose an IAM
address this plugin never calls. It opens neither the client certificate nor the key named there.

google-cloud-pubsub is imported on first use: Hermes loads the plugin for every command, also when it is not needed.
"""

import importlib.util
import json
import threading
import time
from collections.abc import Callable, Iterator
from typing import Any, Optional
from urllib.parse import quote

KEY = "PUBSUB_SERVICE_ACCOUNT_JSON"
FIRESTORE = "https://firestore.googleapis.com"
CALL_SECONDS = 10
# Errors that somebody has to fix, unlike an outage or throttling.
NEEDS_FIXING = frozenset({
    "FAILED_PRECONDITION", "INVALID_ARGUMENT", "NOT_FOUND", "OUT_OF_RANGE", "PERMISSION_DENIED", "UNAUTHENTICATED"})


class CloudError(Exception):
    """A refusal from Firestore. ``code`` is Google's status name."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def installed() -> bool:
    try:
        return all(importlib.util.find_spec(name) for name in ("grpc", "google.auth", "google.pubsub_v1", "requests"))
    except ImportError:  # no google package at all
        return False


def error_code(exc: BaseException) -> str:
    """Google's status name or the exception class. The message can hold resource names and is never logged."""
    if isinstance(exc, CloudError):
        return exc.code
    code = getattr(exc, "code", None)
    return getattr(code(), "name", type(exc).__name__) if callable(code) else type(exc).__name__


def read_key(secret: Optional[str]) -> dict[str, str]:
    """The profile's service account key. ValueError, fit to be shown, when it is missing or something else."""
    if not (secret or "").strip():
        raise ValueError(f"{KEY} is not set in this Hermes profile. The host's Google credentials are not used")
    try:
        key = json.loads(secret)
    except ValueError:
        raise ValueError(f"{KEY} is not JSON. It takes the key itself on one line, not a path") from None
    # Other credential types can name a file to read, an address to ask or a command to run.
    if not isinstance(key, dict) or key.get("type") != "service_account":
        raise ValueError(f"{KEY} is not a service account key")
    if missing := [name for name in ("client_email", "private_key", "private_key_id")
                   if not isinstance(key.get(name), str) or not key[name].strip()]:
        raise ValueError(f"{KEY} has no {', '.join(missing)}")
    if key.get("universe_domain", "googleapis.com") != "googleapis.com":
        raise ValueError(f"{KEY} is for another cloud than googleapis.com")
    return {name: key[name] for name in ("client_email", "private_key", "private_key_id")}


class _Token:
    """One service's bearer token. Several gRPC calls can ask for it at once."""

    def __init__(self, signer: Any, email: str, audience: str):
        self._signer, self._email, self._audience = signer, email, audience
        self._lock = threading.Lock()
        self._issued = 0
        self._value = ""

    def bearer(self) -> str:
        from google.auth import jwt
        with self._lock:
            now = int(time.time())
            # Leave five minutes for clock skew and renew if the clock moved backwards.
            if self._value and self._issued <= now < self._issued + 55 * 60:
                return self._value
            token = jwt.encode(self._signer, {
                "iss": self._email, "sub": self._email, "aud": self._audience, "iat": now, "exp": now + 3600})
            self._value = "Bearer " + token.decode("ascii")
            self._issued = now
            return self._value

    def invalidate(self) -> None:
        with self._lock:
            self._value = ""

    def authorize(self, request: Any) -> Any:
        request.headers["Authorization"] = self.bearer()
        return request


class Cloud:
    """Blocking calls, for worker threads. Pub/Sub at ``endpoint``, and Firestore."""

    def __init__(self, key: dict[str, str], endpoint: str):
        import grpc
        from google.auth import crypt
        from google.iam.v1 import iam_policy_pb2
        from google.protobuf import empty_pb2
        from google.pubsub_v1 import types

        try:
            signer = crypt.RSASigner.from_service_account_info(key)
        except Exception:  # its text could quote the key
            raise ValueError(f"{KEY} has a private_key that cannot be read") from None
        pubsub = _Token(signer, key["client_email"], "https://pubsub.googleapis.com/")

        class Auth(grpc.AuthMetadataPlugin):
            def __call__(self, context: Any, callback: Callable) -> None:
                try:
                    bearer = pubsub.bearer()
                except Exception:
                    callback((), ValueError("Could not sign the Pub/Sub token"))
                    return
                callback((("authorization", bearer),), None)

        self.types, self._iam = types, iam_policy_pb2
        self._firestore_token = _Token(signer, key["client_email"], f"{FIRESTORE}/")
        self._firestore: Any = None
        self._firestore_lock = threading.Lock()
        self._channel = grpc.secure_channel(
            f"{endpoint}:443",
            grpc.composite_channel_credentials(
                grpc.ssl_channel_credentials(), grpc.metadata_call_credentials(Auth())),
            # As in Google's own client: a message can be 10 MB, and a dead connection shows within a minute.
            options=(("grpc.max_receive_message_length", -1), ("grpc.keepalive_time_ms", 30_000)))

        def unary(method: str, request: Any, response: Any) -> Any:
            return self._channel.unary_unary(f"/google.pubsub.v1.{method}", request_serializer=request.serialize,
                                             response_deserializer=response)

        nothing = empty_pb2.Empty.FromString
        self._acknowledge = unary("Subscriber/Acknowledge", types.AcknowledgeRequest, nothing)
        self._lease = unary("Subscriber/ModifyAckDeadline", types.ModifyAckDeadlineRequest, nothing)
        self._describe = unary("Subscriber/GetSubscription", types.GetSubscriptionRequest, types.Subscription.deserialize)
        self._publish = unary("Publisher/Publish", types.PublishRequest, types.PublishResponse.deserialize)
        self._pull = self._channel.stream_stream(
            "/google.pubsub.v1.Subscriber/StreamingPull", request_serializer=types.StreamingPullRequest.serialize,
            response_deserializer=types.StreamingPullResponse.deserialize)
        self._test = self._channel.unary_unary(
            "/google.iam.v1.IAMPolicy/TestIamPermissions",
            request_serializer=iam_policy_pb2.TestIamPermissionsRequest.SerializeToString,
            response_deserializer=iam_policy_pb2.TestIamPermissionsResponse.FromString)

    def close(self) -> None:
        self._channel.close()
        if self._firestore is not None:
            self._firestore.close()

    @staticmethod
    def _route(field: str, resource: str) -> tuple[tuple[str, str], ...]:
        """The header that sends a call to the right region."""
        return (("x-goog-request-params", f"{field}={quote(resource, safe='')}"),)

    def acknowledge(self, subscription: str, ack_ids: list[str]) -> None:
        self._acknowledge(self.types.AcknowledgeRequest(subscription=subscription, ack_ids=ack_ids),
                          timeout=CALL_SECONDS, metadata=self._route("subscription", subscription))

    def lease(self, subscription: str, ack_ids: list[str], seconds: int, timeout: float = CALL_SECONDS) -> None:
        """Hold messages for ``seconds`` more; 0 gives them back."""
        self._lease(self.types.ModifyAckDeadlineRequest(
            subscription=subscription, ack_ids=ack_ids, ack_deadline_seconds=seconds),
            timeout=timeout, metadata=self._route("subscription", subscription))

    def describe(self, subscription: str) -> Any:
        return self._describe(self.types.GetSubscriptionRequest(subscription=subscription), timeout=CALL_SECONDS,
                              metadata=self._route("subscription", subscription))

    def granted(self, resource: str, *permissions: str) -> set[str]:
        """Which of ``permissions`` the key has on a topic or subscription."""
        return set(self._test(self._iam.TestIamPermissionsRequest(resource=resource, permissions=permissions),
                              timeout=CALL_SECONDS, metadata=self._route("resource", resource)).permissions)

    def publish(self, topic: str, record: dict[str, Any], attributes: dict[str, str]) -> None:
        message = self.types.PubsubMessage(data=json.dumps(record, ensure_ascii=False).encode(), attributes=attributes)
        self._publish(self.types.PublishRequest(topic=topic, messages=[message]), timeout=CALL_SECONDS,
                      metadata=self._route("topic", topic))

    def pull(self, requests: Iterator[Any], subscription: str) -> Any:
        return self._pull(requests, metadata=self._route("subscription", subscription))

    def create_document(self, collection: str, name: str, record: dict[str, Any], delete_at: int) -> bool:
        """Store ``record`` as a new Firestore document. False when there is one with this name; it stays as it is."""
        fields = {key: _firestore_value(value) for key, value in record.items()}
        fields["ttl"] = {"timestampValue": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(delete_at))}
        with self._firestore_lock:  # a requests session is not made for several threads
            response = self._firestore_session().post(
                f"{FIRESTORE}/v1/{quote(collection, safe='/()')}",
                params={"documentId": name, "mask.fieldPaths": "request_id"},  # don't send the answer back to us
                json={"fields": fields}, timeout=CALL_SECONDS, allow_redirects=False)
            if response.status_code == 401:
                self._firestore_token.invalidate()  # the outbox retries with a fresh token
                raise CloudError("UNAUTHENTICATED")
        if response.status_code == 200:
            return True
        try:
            code = str(response.json()["error"]["status"])
        except (ValueError, KeyError, TypeError):
            code = f"HTTP_{response.status_code}"
        if code == "ALREADY_EXISTS":
            return False
        raise CloudError(code)

    def _firestore_session(self) -> Any:
        if self._firestore is None:
            import requests
            session = requests.Session()
            # Without an auth of its own, requests takes one from the host's ~/.netrc.
            session.auth = self._firestore_token.authorize
            # And it looks there again to prepare for a redirect, also when it is told not to follow any.
            session.get_redirect_target = lambda response: None
            self._firestore = session
        return self._firestore


def _firestore_value(value: Any) -> dict[str, Any]:
    if value is None:
        return {"nullValue": None}
    if isinstance(value, bool):
        return {"booleanValue": value}
    if isinstance(value, int):
        return {"integerValue": str(value)}
    if isinstance(value, dict):
        return {"mapValue": {"fields": {key: _firestore_value(item) for key, item in value.items()}}}
    return {"stringValue": str(value)}


class Stream:
    """One StreamingPull call. :meth:`listen` blocks until the call ends, :meth:`stop` ends it from any thread.

    This is the plain call and not ``subscribe()`` of Google's client: that one hides a lost connection, retries by
    itself and needed over 4 seconds to stop while offline. Hermes allows 5 for everything."""

    BEAT_SECONDS = 30  # Google closes a stream whose client says nothing; its own client uses the same interval
    MAX_BYTES = 50 * 1024 * 1024  # not acknowledged yet, at once
    LIVED_SECONDS = 10  # a stream that lasted this long worked

    def __init__(self, cloud: Cloud, subscription: str, *, lease_seconds: int, max_messages: int):
        self._cloud, self._subscription = cloud, subscription
        self._lease_seconds, self._max_messages = lease_seconds, max_messages
        self._over = threading.Event()
        self._lock = threading.Lock()
        self._call: Any = None
        self.lived = False

    def listen(self, deliver: Callable[[list[Any]], None]) -> None:
        with self._lock:
            if self._over.is_set():
                return
            began = time.monotonic()
            self._call = self._cloud.pull(self._requests(), self._subscription)
        try:
            for response in self._call:
                if response.received_messages:
                    self.lived = True
                    deliver(list(response.received_messages))
        finally:
            self.lived = self.lived or time.monotonic() - began >= self.LIVED_SECONDS
            self._over.set()

    def stop(self) -> None:
        with self._lock:
            self._over.set()
            if self._call is not None:
                self._call.cancel()

    def _requests(self) -> Iterator[Any]:
        request = self._cloud.types.StreamingPullRequest
        yield request(subscription=self._subscription, stream_ack_deadline_seconds=self._lease_seconds,
                      max_outstanding_messages=self._max_messages, max_outstanding_bytes=self.MAX_BYTES)
        while not self._over.wait(self.BEAT_SECONDS):
            yield request()
