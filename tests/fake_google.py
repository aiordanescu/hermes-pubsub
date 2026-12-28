"""Google on this machine: Pub/Sub over gRPC, Firestore over REST, and the only way to either of them.

The plugin has no setting for a test address, so nothing in it is patched. It connects to ``pubsub.googleapis.com:443``
through :class:`Proxy`, which every process here is told to use. The proxy writes down each address somebody asks for. For
Google's names it ends the TLS connection with a certificate of the tests' own authority and passes the bytes on to the
fakes below; everything else is refused. So a test can see where traffic was meant to go and whose key signed it.
"""

import asyncio
import datetime
import json
import ssl
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import grpc
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from google.auth import jwt
from google.iam.v1 import iam_policy_pb2
from google.protobuf import empty_pb2
from google.pubsub_v1 import types

PROJECT = "projects/test-project"
_PEM = serialization.Encoding.PEM


def _certificate(subject, key, issuer=None, issuer_key=None, names=()):
    now = datetime.datetime.now(datetime.timezone.utc)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, subject)])
    builder = (x509.CertificateBuilder().subject_name(name).issuer_name(issuer or name).public_key(key.public_key())
               .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(days=1))
               .not_valid_after(now + datetime.timedelta(days=2))
               .add_extension(x509.BasicConstraints(ca=issuer is None, path_length=None), critical=True)
               # Python 3.13 and later insist on these.
               .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
               .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key((issuer_key or key).public_key()), False)
               .add_extension(x509.KeyUsage(
                   digital_signature=True, key_cert_sign=issuer is None, crl_sign=issuer is None, key_encipherment=False,
                   content_commitment=False, data_encipherment=False, key_agreement=False, encipher_only=False,
                   decipher_only=False), critical=True))
    if names:
        builder = builder.add_extension(x509.SubjectAlternativeName([x509.DNSName(one) for one in names]), False)
        # macOS, which Hermes asks there, insists on this one.
        builder = builder.add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
    return builder.sign(issuer_key or key, hashes.SHA256())


def _private(key):
    return key.private_bytes(_PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())


class Authority:
    """Writes ``ca.pem`` and gives the proxy its server certificate."""

    def __init__(self, folder: Path):
        ca_key, key = ec.generate_private_key(ec.SECP256R1()), ec.generate_private_key(ec.SECP256R1())
        ca = _certificate("test authority", ca_key)
        names = ("*.googleapis.com",)
        server = _certificate("googleapis.com", key, ca.subject, ca_key, names)
        self.ca = folder / "ca.pem"
        self.ca.write_bytes(ca.public_bytes(_PEM))
        chain = folder / "server.pem"
        chain.write_bytes(_private(key) + server.public_bytes(_PEM))
        self._chain = chain

    def context(self, protocol):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self._chain)
        context.set_alpn_protocols([protocol])
        return context


def service_account(name):
    """``(key file as a dict, public certificate)``."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return {
        "type": "service_account", "project_id": "test-project", "private_key_id": f"id-of-{name}",
        "private_key": _private(key).decode(), "client_email": f"{name}@test-project.iam.gserviceaccount.com",
        "client_id": "1", "token_uri": "https://oauth2.googleapis.com/token",
    }, _certificate(name, key).public_bytes(_PEM).decode()


class Proxy:
    """An HTTP proxy for CONNECT. ``routes`` maps the kind of Google host to ``(ALPN protocol, local port)``."""

    def __init__(self, authority, routes):
        self.asked = []  # every host:port somebody wanted
        self.up = True
        self._routes = {kind: (authority.context(protocol), port) for kind, (protocol, port) in routes.items()}
        self._loop = asyncio.new_event_loop()
        self._writers = set()
        ready = threading.Event()

        async def serve():
            # The large limit keeps the reader from pausing. If it pauses while start_tls() is at work, asyncio later
            # resumes the wrong transport and a large upload hangs.
            server = await asyncio.start_server(self._client, "127.0.0.1", 0, limit=4 * 2**20)
            self.url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            ready.set()
            await asyncio.Event().wait()

        threading.Thread(target=self._loop.run_until_complete, args=(serve(),), daemon=True).start()
        ready.wait(10)

    def cut(self):
        """Break every open connection, without a goodbye."""
        def abort():
            for writer in list(self._writers):
                writer.transport.abort()
        self._loop.call_soon_threadsafe(abort)

    async def _client(self, reader, writer):
        out = None
        self._writers.add(writer)
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1")
            method, address, _ = head.split(" ", 2)
            self.asked.append(address if method == "CONNECT" else f"{method} {address}")
            host, _, port = address.partition(":")
            kind = host.removesuffix(".googleapis.com").rpartition("-")[2] if host.endswith(".googleapis.com") else ""
            if method != "CONNECT" or port != "443" or kind not in self._routes or not self.up:
                writer.write(b"HTTP/1.1 503 No\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                await writer.drain()
                return
            context, local = self._routes[kind]
            writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
            await writer.drain()
            await writer.start_tls(context)
            back, out = await asyncio.open_connection("127.0.0.1", local)
            await asyncio.wait([asyncio.ensure_future(self._pump(*pair)) for pair in ((reader, out), (back, writer))],
                               return_when=asyncio.FIRST_COMPLETED)
        except (OSError, EOFError, ssl.SSLError, ValueError):
            pass
        finally:
            self._writers.discard(writer)
            for one in (writer, out):
                if one is not None:
                    one.transport.abort()

    @staticmethod
    async def _pump(reader, writer):
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        except (OSError, ssl.SSLError):
            pass


class Message:
    def __init__(self, number, data, attributes, age):
        self.id, self.data, self.attributes = str(number), data, attributes
        self.published = time.time() - age
        self.until, self.ack_id, self.deliveries, self.stream = 0.0, "", 0, None


class FakeGoogle:
    """Pub/Sub and Firestore behind one switch: :meth:`fail` makes calls fail."""

    def __init__(self, folder):
        self.key, certificate = service_account("plugin")
        self.host_key, host_certificate = service_account("host")
        self._certificates = {self.key["private_key_id"]: certificate, self.host_key["private_key_id"]: host_certificate}
        self._lock = threading.Condition()
        self._count = 0
        self.reset()
        self._pubsub = grpc.server(ThreadPoolExecutor(64), options=[("grpc.max_receive_message_length", -1)])
        self._pubsub.add_generic_rpc_handlers((self._handlers(),))
        pubsub_port = self._pubsub.add_insecure_port("127.0.0.1:0")
        self._pubsub.start()
        self._firestore = ThreadingHTTPServer(("127.0.0.1", 0), self._rest())
        self._firestore.daemon_threads = True
        threading.Thread(target=self._firestore.serve_forever, daemon=True).start()
        self.authority = Authority(folder)
        self.proxy = Proxy(self.authority, {
            "pubsub": ("h2", pubsub_port), "firestore": ("http/1.1", self._firestore.server_port)})

    def reset(self):
        with self._lock:
            self.calls = []
            self.tokens = defaultdict(list)  # audience -> tokens received, in order
            self.signers = defaultdict(list)  # account name -> the calls it signed
            self.error, self.only = "", ""
            self.denied = set()  # (resource, permission)
            self.topics, self.subscriptions = set(), {}
            self.queues = defaultdict(list)  # subscription -> messages not acknowledged yet
            self.published = defaultdict(list)  # topic -> (record, attributes) from the plugin
            self.documents = {}
            self.given_back = []  # message ids, whose lease was ended on purpose
            self.epoch = time.monotonic()  # ends the streams of the test before
            self._lock.notify_all()
        if hasattr(self, "proxy"):
            self.proxy.asked.clear()
            self.proxy.up = True

    def close(self):
        self._pubsub.stop(0)
        self._firestore.shutdown()

    # -- What a test does ---------------------------------------------------

    def environment(self):
        """What a process needs to end up here."""
        return {"https_proxy": self.proxy.url, "HTTPS_PROXY": self.proxy.url, "HTTP_PROXY": "http://127.0.0.1:9",
                "no_proxy": "127.0.0.1,localhost", "NO_PROXY": "127.0.0.1,localhost",
                "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH": str(self.authority.ca),
                "REQUESTS_CA_BUNDLE": str(self.authority.ca)}

    def topic(self, name="topic"):
        self._count += 1
        self.topics.add(topic := f"{PROJECT}/topics/{name}-{self._count}")
        return topic

    def subscription(self, topic="", **settings):
        topic = topic or self.topic("requests")
        name = f"{PROJECT}/subscriptions/{topic.rpartition('/')[2]}"
        self.subscriptions[name] = types.Subscription(name=name, topic=topic, **settings)
        return name

    def collection(self):
        self._count += 1
        return f"{PROJECT}/databases/(default)/documents/replies-{self._count}"

    def fail(self, code="", only=""):
        """Every call, or the ones whose name contains ``only``, ends with ``code``. Open streams end too."""
        with self._lock:
            self.error, self.only = code, only
            self._lock.notify_all()

    def put(self, subscription, body=None, *, age=0, attributes=None, message_id="", **fields):
        data = body if isinstance(body, bytes) else (json.dumps(fields) if body is None else body).encode()
        with self._lock:
            self._count += 1
            message = Message(message_id or self._count, data, attributes or {}, age)
            self.queues[subscription].append(message)
            self._lock.notify_all()
        return message.id

    def redeliver(self, subscription):
        """End every lease now, as after a network problem."""
        with self._lock:
            for message in self.queues[subscription]:
                message.until = 0.0
            self._lock.notify_all()

    def held(self, subscription):
        with self._lock:
            return sum(message.until > time.monotonic() for message in self.queues[subscription])

    def left(self, subscription):
        with self._lock:
            return len(self.queues[subscription])

    def document(self, collection, name):
        return self.documents.get(f"{collection}/{name}")

    # -- Pub/Sub ------------------------------------------------------------

    def _enter(self, name, token, audience):
        """Count the call and say what is wrong with it: a status name, or nothing."""
        self.calls.append(name)
        self.tokens[audience].append(token)
        try:
            kid = jwt.decode_header(token)["kid"]
            claims = jwt.decode(token, certs=self._certificates[kid], audience=audience)
        except Exception as exc:
            self.signers[f"nobody ({type(exc).__name__})"].append(name)
            return "UNAUTHENTICATED"
        assert claims["iss"] == claims["sub"]
        self.signers[claims["iss"].partition("@")[0]].append(name)
        return self.error if self.only in name else ""

    def _handlers(self):
        fake = self

        def refuse(context, code):
            context.abort(grpc.StatusCode[code], "secret-resource-name")

        def unary(name, request_type, work):
            def handle(request, context):
                metadata = dict(context.invocation_metadata())
                assert metadata["x-goog-request-params"].partition("=")[2].startswith("projects%2F")
                token = metadata.get("authorization", "").removeprefix("Bearer ")
                if code := fake._enter(name, token, "https://pubsub.googleapis.com/"):
                    refuse(context, code)
                result = work(request)
                if isinstance(result, str):
                    refuse(context, result)
                return result

            def write(message):
                return message.SerializeToString() if hasattr(message, "SerializeToString") else type(message).serialize(message)
            return grpc.unary_unary_rpc_method_handler(
                handle, getattr(request_type, "deserialize", None) or request_type.FromString, write)

        def pull(requests, context):
            token = dict(context.invocation_metadata()).get("authorization", "").removeprefix("Bearer ")
            if code := fake._enter("StreamingPull", token, "https://pubsub.googleapis.com/"):
                refuse(context, code)
            yield from fake._stream(next(requests), requests, context, refuse)

        methods = {
            "/google.pubsub.v1.Subscriber/Acknowledge": unary("Acknowledge", types.AcknowledgeRequest, self._acknowledge),
            "/google.pubsub.v1.Subscriber/ModifyAckDeadline": unary(
                "ModifyAckDeadline", types.ModifyAckDeadlineRequest, self._lease),
            "/google.pubsub.v1.Subscriber/GetSubscription": unary(
                "GetSubscription", types.GetSubscriptionRequest,
                lambda request: self.subscriptions.get(request.subscription, "NOT_FOUND")),
            "/google.pubsub.v1.Publisher/Publish": unary("Publish", types.PublishRequest, self._publish),
            "/google.iam.v1.IAMPolicy/TestIamPermissions": unary(
                "TestIamPermissions", iam_policy_pb2.TestIamPermissionsRequest, self._permissions),
            "/google.pubsub.v1.Subscriber/StreamingPull": grpc.stream_stream_rpc_method_handler(
                pull, types.StreamingPullRequest.deserialize, types.StreamingPullResponse.serialize)}

        class Handlers(grpc.GenericRpcHandler):
            def service(self, details):
                return methods.get(details.method)
        return Handlers()

    def _stream(self, first, requests, context, refuse):
        subscription, seconds = first.subscription, first.stream_ack_deadline_seconds
        stream, epoch = object(), self.epoch
        gone = threading.Event()

        def ended():
            gone.set()
            with self._lock:
                self._lock.notify_all()
        context.add_callback(ended)
        while not gone.is_set():
            batch, code = [], ""
            with self._lock:
                now = time.monotonic()
                if self.epoch != epoch or (self.error and self.only in "StreamingPull"):
                    code = self.error or "UNAVAILABLE"
                elif subscription not in self.subscriptions:
                    code = "NOT_FOUND"
                else:
                    messages = self.queues[subscription]
                    room = (first.max_outstanding_messages or 1000) - sum(
                        one.stream is stream and one.until > now for one in messages)
                    for message in [one for one in messages if one.until <= now][:max(room, 0)]:
                        message.until, message.stream = now + seconds, stream
                        message.deliveries += 1
                        message.ack_id = f"{message.id}/{message.deliveries}"
                        batch.append(message)
                    if not batch:
                        self._lock.wait(0.2)
            if code:
                refuse(context, code)
            if batch:
                yield types.StreamingPullResponse(received_messages=[types.ReceivedMessage(
                    ack_id=one.ack_id, message=types.PubsubMessage(
                        data=one.data, attributes=one.attributes, message_id=one.id,
                        publish_time=datetime.datetime.fromtimestamp(one.published, datetime.timezone.utc)))
                    for one in batch])

    def _current(self, request):
        """The messages these ids still count for. Google says OK to the others too."""
        return [one for one in self.queues[request.subscription]
                if one.ack_id in request.ack_ids and one.until > time.monotonic()]

    def _acknowledge(self, request):
        with self._lock:
            done = self._current(request)
            self.queues[request.subscription] = [one for one in self.queues[request.subscription] if one not in done]
            self._lock.notify_all()
        return empty_pb2.Empty()

    def _lease(self, request):
        with self._lock:
            for message in self._current(request):
                if not request.ack_deadline_seconds:
                    self.given_back.append(message.id)
                message.until = time.monotonic() + request.ack_deadline_seconds if request.ack_deadline_seconds else 0.0
            self._lock.notify_all()
        return empty_pb2.Empty()

    def _permissions(self, request):
        if request.resource not in self.topics and request.resource not in self.subscriptions:
            return "NOT_FOUND"
        return iam_policy_pb2.TestIamPermissionsResponse(
            permissions=[one for one in request.permissions if (request.resource, one) not in self.denied])

    def _publish(self, request):
        if request.topic not in self.topics:
            return "NOT_FOUND"
        for message in request.messages:
            self.published[request.topic].append((json.loads(message.data), dict(message.attributes)))
            for name, subscription in self.subscriptions.items():
                if subscription.topic == request.topic:
                    self.put(name, message.data, attributes=dict(message.attributes))
        return types.PublishResponse(message_ids=["1"] * len(request.messages))

    # -- Firestore ----------------------------------------------------------

    def _rest(self):
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                url = urlsplit(self.path)
                token = self.headers.get("Authorization", "").removeprefix("Bearer ")
                name = f"{unquote(url.path).removeprefix('/v1/')}/{parse_qs(url.query)['documentId'][0]}"
                code = fake._enter("createDocument", token, "https://firestore.googleapis.com/")
                if code == "MOVED":
                    self.send_response(302)
                    self.send_header("Location", "https://firestore.googleapis.com/elsewhere")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if not code and name in fake.documents:
                    code = "ALREADY_EXISTS"
                if code:
                    self._json({"UNAUTHENTICATED": 401, "UNAVAILABLE": 503, "ALREADY_EXISTS": 409}.get(code, 403),
                               {"error": {"status": code, "message": "secret-resource-name"}})
                    return
                fake.documents[name] = {key: _plain(value) for key, value in body["fields"].items()}
                self._json(200, {"name": name})

            def _json(self, status, payload):
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
        return Handler


def _plain(value):
    (kind, content), = value.items()
    if kind == "mapValue":
        return {key: _plain(item) for key, item in content["fields"].items()}
    if kind == "timestampValue":
        return datetime.datetime.fromisoformat(content)
    return {"nullValue": lambda _: None, "integerValue": int}.get(kind, lambda one: one)(content)
