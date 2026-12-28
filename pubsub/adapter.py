"""Google Cloud Pub/Sub platform: one subscription in, one outcome per request out, and messages of the agent's own.

The settings are in config.yaml under ``platforms.pubsub.extra`` (settings.py). The only secret is
PUBSUB_SERVICE_ACCOUNT_JSON of the Hermes profile. The host supplies neither the Google credentials nor the endpoints
(cloud.py). PUBSUB_ALLOWED_USERS lists subscription names.
Identity: whoever may publish to the topic may talk to the agent. ``user_id`` and ``chat_id`` are the subscription's
name and ``thread_id`` is the conversation; the ``sender`` field is an unverified label and grants nothing.

Life of a request: receive -> wait for its conversation and a free slot -> check expiry -> hand it to Hermes -> claim it
in SQLite right before the first model call -> acknowledge -> run -> record the outcome in SQLite -> deliver it. After
the claim it never runs again, so a crash can lose a turn but not repeat one; the next start reports such a request as
``interrupted``. Nothing relies on an acknowledgement having worked: Google answers OK even to one that came too late.
A request that Hermes turned away before the claim stays here, held, and is tried again.
A cancel message claims a request that has not begun, so it never will, and sends ``/stop`` to one that has.

The other way round: what Hermes sends to ``pubsub:<target>``, from a chat, a scheduled job or ``hermes send``, goes to
that target's topic. It needs no request and no running gateway.
"""

import asyncio
import contextlib
import logging
import random
import re
import sqlite3
import sys
import threading
import time
import types
import uuid
from collections.abc import Callable
from typing import Any, Optional
from weakref import WeakValueDictionary

from hermes_sdk import HookContext, Plugin, Services, SetupContext, turn as turn_hooks
from hermes_sdk.hooks import BlockTurn, TurnEnded, TurnInput, TurnReply
from hermes_sdk.platform import (
    ApprovalCard, Authorized, ChatInfo, Dispatch, Inbound, Media, Outbound, Platform, PlatformDashboard,
    PlatformSettings, PlatformTraits, Receipt, ReportFailure, SendPolicy)
from hermes_sdk.surface import PromptSession

from .cloud import KEY, NEEDS_FIXING, Cloud, Stream, error_code, installed, read_key
from .messages import (
    Request, cut_at_sentence, outbound_record, parse_request, reply_record, sendable, strip_markdown, with_attachments)
from .settings import REPLY_CHARS_LIMIT, Settings, read_settings
from .store import RequestStore

logger = logging.getLogger(__name__)

# On everything published here. A message that has it is our own, come back through a mix-up of topics.
ORIGIN = {"origin": "hermes-pubsub"}
BACKOFF_SECONDS = (1, 2, 5, 10, 30, 60)
SEND_RETRY_SECONDS = (1, 3)
# Google keeps a message for at most 31 days. An older one is a replay, and its id may be forgotten here (store.py).
MAX_AGE_SECONDS = 31 * 86_400

# Hermes' final replies to a message it never started. After any other reply without a hook call the request may have
# run where our hooks don't, for example in another profile.
NEVER_STARTED = re.compile(
    r"Stopped (before this turn started|waiting for another Hermes process on this session)\. "
    r"Your message was not processed\."
    r"|Hermes is at the active session limit \(\d+/\d+\)\. .*Try again when another session finishes\."
    r"|\S+ Hermes is paused.*\. New work is on hold; run `hermes resume` to pick things back up\.", re.DOTALL)

PLATFORM_HINT = (
    "You are answering a request that arrived through Google Cloud Pub/Sub. Only your final answer is returned, "
    "once, as text without attachments. Nobody can answer a question or approve a command during this turn, and "
    "background work cannot report back here, so wait for it, finish now and say plainly what you could not do.")
OUTBOUND_PROMPT = (
    "You can send a message of your own through Google Cloud Pub/Sub, to these targets:\n{targets}\n"
    "Use one like any other target: run `{hermes} send --to pubsub:{example} \"text\"`, or make it the delivery target "
    "of a scheduled job. Send text without attachments that makes sense on its own later. Send one only when the user "
    "or a job asks for it.")
DENY_REASON = "This request came through Pub/Sub, so nobody can approve commands."


class _Turn:
    """One request while Hermes has it. Hooks fill it in from worker threads, the transport from the loop."""

    def __init__(self, request: Request, store: RequestStore, message_id: Optional[str] = None):
        self.request = request
        self.message_id = message_id or request.request_id  # Hermes' id for this attempt
        self._store = store
        self._loop = asyncio.get_running_loop()
        self._changed = asyncio.Event()
        self._lock = threading.Lock()  # begin() against close()
        self.closed = False
        self.working = False  # between processing_started and processing_finished
        self.processed = False  # processing_finished, even if no hook ran
        self.began = False  # claimed, the model may have been called
        self.stopped = False
        self.cancelled = False  # by a cancel message
        self.turned_away = False  # a final reply without a claim: a notice, or an answer from where our hooks don't run
        self.never_started = False  # Hermes said so
        self.problem = ""  # why begin() refused: expired, duplicate, store
        self.turn_id: Optional[str] = None
        self.ended: Optional[TurnEnded] = None  # Hermes' own verdict
        self.answer: Optional[str] = None  # the model's final text, before display settings
        self.final: Optional[str] = None  # what Hermes sent as the final reply
        self.attachments: list[tuple[str, str]] = []  # links and paths Hermes cut out of the final reply

    def signal(self) -> None:
        with contextlib.suppress(RuntimeError):  # the loop is closed
            self._loop.call_soon_threadsafe(self._changed.set)

    async def until(self, check: Callable[[], Any], timeout: Optional[float] = None) -> bool:
        """Wait for ``check()``; False when the time ran out first."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(timeout):
                while not check():
                    self._changed.clear()
                    await self._changed.wait()
        return bool(check())

    def begin(self, turn_id: Optional[str]) -> bool:
        """The last moment before work begins: claim the request, durably. Worker thread."""
        with self._lock:
            if self.closed:
                return False
            if not self.began:
                if self.request.expired():
                    self.problem = "expired"
                else:
                    try:
                        if not self._store.claim(self.request.request_id, self.request.conversation_id):
                            self.problem = "duplicate"
                    except sqlite3.Error as exc:
                        logger.error("Could not claim request %s (%s)", self.request.request_id, type(exc).__name__)
                        self.problem = "store"
            if not self.problem:
                self.began = self.working = True
            self.turn_id, self.answer, self.ended = turn_id, None, None
        self.signal()
        return self.began

    def close(self) -> None:
        """Nothing begins after this."""
        with self._lock:
            self.closed = True


class _Held:
    """A message that Google has handed out and that is kept from being handed out again."""

    def __init__(self, ack_id: str, message_id: str, request: Request):
        self.ack_id = ack_id  # of the latest delivery; an older one may not count any more
        self.message_id = message_id
        self.request = request
        self.known = False  # its request was claimed before
        self.dispatched = False  # Hermes may still have it, even during a retry delay
        self.waiting = False  # nothing happens to it at the moment
        self.task: Optional[asyncio.Task] = None


# Hermes can reimport the hooks and keep the old adapter. Share their state across imports, outside the plugin
# package. Raise the version if the maps or _Turn change incompatibly.
_RUNTIME = "_hermes_pubsub_runtime_v1"
_shared = vars(sys.modules.setdefault(_RUNTIME, types.ModuleType(_RUNTIME)))
_live: dict[str, object] = _shared.setdefault("live", {})
_live_lock = _shared.setdefault("lock", threading.Lock())
# (profile's data folder, subscription name, conversation) -> its one open request, shared by the transport and the
# hooks. The folder is in it because a gateway can serve several profiles, whose subscriptions may have the same name.
_TURNS: dict[tuple[str, str, str], _Turn] = _shared.setdefault("turns", {})
# (folder, subscription, request id) -> the next Hermes message id, or None if another attempt is unsafe.
_next_ids: dict[tuple[str, str, str], Optional[str]] = _shared.setdefault("next_ids", {})
# The data folders of the profiles whose turns call our hooks, on any platform. In a profile in proxy mode another
# Hermes does the work, and no hook runs here.
_hooks_run: set[str] = _shared.setdefault("hooks_run", set())


# -- Messages of the agent's own ----------------------------------------------


def _parse_target(ref: str) -> Optional[tuple[str, Optional[str]]]:
    name = ref.strip().lower()
    return (name, None) if re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", name) else None


async def _send_outbound(services: Services, message: Outbound, platform: PlatformSettings) -> Receipt:
    """Send without a gateway, for example for ``hermes send``."""
    try:
        settings = read_settings(platform.extra)
        key = read_key(services.secrets.get(KEY))
    except ValueError as exc:
        return Receipt(success=False, permanent=True, error=f"Pub/Sub: {exc}")
    except RuntimeError:
        return Receipt(success=False, error="Pub/Sub profile is no longer available")
    return await _publish_outbound(message, settings, key)


async def _publish_outbound(message: Outbound, settings: Settings, key: dict[str, str]) -> Receipt:
    """Publish one message to a target."""
    def refuse(why: str) -> Receipt:
        return Receipt(success=False, permanent=True, error=why)

    target = settings.targets.get(message.chat_id)
    if target is None:
        names = ", ".join(f"pubsub:{name}" for name in settings.targets) or "none"
        return refuse(f"No such Pub/Sub target. In platforms.pubsub.extra.targets: {names}")
    if message.payload is not None:
        return refuse("Pub/Sub messages have no attachments")
    text = sendable(strip_markdown(message.text) if settings.strip_markdown else message.text.strip())
    if not text:
        return refuse("The message is empty")
    record = outbound_record(message.chat_id, *cut_at_sentence(text, settings.max_reply_chars))

    def publish() -> None:
        cloud = Cloud(key, settings.endpoint)
        try:
            for delay in (*SEND_RETRY_SECONDS, None):
                try:
                    cloud.publish(target.topic, record, {"kind": record["kind"], **ORIGIN})
                    return
                except Exception as exc:  # a repeated message has the same id
                    if delay is None or error_code(exc) in NEEDS_FIXING:
                        raise
                time.sleep(delay)
        finally:
            cloud.close()

    try:
        await asyncio.to_thread(publish)
    except Exception as exc:
        why = str(exc) if isinstance(exc, ValueError) else error_code(exc)
        logger.warning("[pubsub] Could not send %s to %s (%s)", record["id"], record["kind"], why)
        return Receipt(success=False, error=f"Cannot publish to Pub/Sub target {record['kind']}: {why}")
    logger.info("[pubsub] Sent %s to %s (%d characters)", record["id"], record["kind"], len(record["text"]))
    return Receipt(success=True, message_id=record["id"])


class PubsubTransport:
    """A StreamingPull stream in; Pub/Sub messages or Firestore documents out."""

    # Short, because a message can be held by nobody, after a crash for example. One that waits here is renewed.
    LEASE_SECONDS = 30
    RENEW_SECONDS = 10
    REPLY_RETRY_SECONDS = (0.5, 2)
    # How long Hermes may leave a request alone before it counts as turned away. After a start Hermes sets messages
    # aside until it has restored its sessions, and runs them then.
    START_SECONDS = 120
    FINISH_SECONDS = 60  # from Hermes' end report to the end of its processing
    SETTLE_SECONDS = 0.5  # Hermes frees a conversation just after it reports the end
    TURNED_AWAY_SECONDS = (5, 10, 20, 40, 60)
    MAX_ATTEMPTS = 8  # after that a request Hermes keeps turning away is answered with not_run
    # The gateway gives disconnect() 5 seconds.
    CLOSE_SECONDS = 3
    GIVE_BACK_SECONDS = 1

    def __init__(self, services: Services, platform: PlatformSettings):
        # On reload Hermes disposes these services before it drains and disconnects the adapter.
        folder = services.data_dir
        self._settings, self._key, self._config_error = Settings(), {}, ""
        try:
            self._settings = read_settings(platform.extra)
            if not self._settings.subscription:
                raise ValueError("subscription is not set")
            self._key = read_key(services.secrets.get(KEY))
            # In proxy mode another Hermes runs the turns, without our hooks to tell an answer from a failure.
            if (services.secrets.get("GATEWAY_PROXY_URL") or "").strip():
                self._config_error = "Pub/Sub does not work in gateway proxy mode"
        except ValueError as exc:
            self._config_error = f"Pub/Sub: {exc}"
        self._name = self._settings.name
        self._scope = (str(folder), self._name)
        self._replies = bool(self._settings.reply_topic or self._settings.reply_collection)
        self._store = RequestStore(folder)
        self._cloud: Optional[Cloud] = None
        self._stream: Optional[Stream] = None
        self._dispatch: Optional[Dispatch] = None
        self._report_failure: Optional[ReportFailure] = None
        self._loops: list[asyncio.Task] = []
        self._held: dict[str, _Held] = {}  # by message id
        self._tasks: set[asyncio.Task] = set()
        self._denials: set[asyncio.Task] = set()
        self._locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._slots = asyncio.Semaphore(self._settings.max_concurrency)
        self._paused_until = 0.0
        self._sending: set[str] = set()
        self._unsent = asyncio.Event()
        self._closing = False

    # -- Connection lifecycle -----------------------------------------------

    async def connect(self, dispatch: Dispatch, *, report_failure: ReportFailure, is_reconnect: bool,
                      authorized: Authorized) -> bool:
        self._dispatch, self._report_failure = dispatch, report_failure
        if self._config_error:
            return await self._refuse(self._config_error, retryable=False)
        # Checked here so that a missing allowlist entry leaves the messages where they are.
        if not await authorized(self._name, "dm", self._name):
            return await self._refuse(f"Subscription {self._name!r} is not in PUBSUB_ALLOWED_USERS", retryable=False)
        try:
            self._cloud = await asyncio.to_thread(Cloud, self._key, self._settings.endpoint)
        except ValueError as exc:
            return await self._refuse(f"Pub/Sub: {exc}", retryable=False)
        try:
            if problem := await self._call(self._check):
                self._cloud.close()
                return await self._refuse(problem, retryable=True)
            await asyncio.to_thread(self._store.open)
            await self._report_interrupted()
        except Exception as exc:
            self._cloud.close()
            what = "Cannot open the request store" if isinstance(exc, (sqlite3.Error, OSError)) else (
                f"Cannot use Pub/Sub subscription {self._name}")
            return await self._refuse(f"{what}: {error_code(exc)}", retryable=True)
        self._closing = False
        self._unsent.set()  # replies of an earlier process
        self._loops = [asyncio.create_task(loop()) for loop in (self._stream_loop, self._lease_loop, self._outbox_loop)]
        settings = self._settings
        logger.info("[pubsub] Listening on subscription %s, replies go to %s", self._name,
                    f"topic {settings.reply_topic.rpartition('/')[2]}" if settings.reply_topic
                    else f"collection {settings.reply_collection.rpartition('/')[2]}" if settings.reply_collection
                    else "nobody (one-way)")
        return True

    async def _refuse(self, message: str, *, retryable: bool) -> bool:
        logger.error("[pubsub] %s", message)
        await self._report_failure(message, retryable=retryable)
        return False

    def _check(self) -> str:
        """Why this subscription and these topics can't work, found out before the first message. Blocking."""
        settings, cloud = self._settings, self._cloud
        topics = {f"target {name}": target.topic for name, target in settings.targets.items()}
        granted = cloud.granted(settings.subscription, "pubsub.subscriptions.consume", "pubsub.subscriptions.get")
        if "pubsub.subscriptions.consume" not in granted:
            return f"The key may not read subscription {self._name}. It needs the role Pub/Sub Subscriber on it"
        if settings.reply_topic:
            topics = {"reply_topic": settings.reply_topic, **topics}
            if not cloud.granted(settings.reply_topic, "pubsub.topics.publish"):
                return "The key may not publish to reply_topic. It needs the role Pub/Sub Publisher on it"
        for name, target in settings.targets.items():
            try:
                problem = "" if cloud.granted(target.topic, "pubsub.topics.publish") else "no right to publish"
            except Exception as exc:  # one broken target doesn't stop the others
                problem = error_code(exc)
            if problem:
                logger.warning("[pubsub] Target %s will not work (%s)", name, problem)
        if "pubsub.subscriptions.get" not in granted:
            logger.info("[pubsub] The key may not look at the subscription's settings, so they are not checked")
            return ""
        info = cloud.describe(settings.subscription)
        if own := [name for name, topic in topics.items() if topic == info.topic]:
            return f"{own[0]} is the topic of the request subscription, so the agent would answer itself"
        if info.push_config.push_endpoint or info.bigquery_config.table or info.cloud_storage_config.bucket:
            return f"Subscription {self._name} is not a pull subscription"
        if info.expiration_policy.ttl:
            logger.warning("[pubsub] Google deletes subscription %s after a time without use; set it to never expire",
                           self._name)
        return ""

    async def disconnect(self) -> None:
        self._closing = True
        if self._stream is not None:
            self._stream.stop()
        for task in self._loops:
            if task is not asyncio.current_task():
                task.cancel()
        for turn in self._open_turns():
            turn.stopped = True
            turn.signal()
        for held in self._held.values():
            if held.waiting:
                held.task.cancel()
        if self._tasks:
            _, late = await asyncio.wait(self._tasks, timeout=self.CLOSE_SECONDS)
            for task in late:  # its outcome is in the store or is reported at the next start
                task.cancel()
        for held in self._held.values():
            if held.dispatched:
                # This process may still start it. After a real restart the redelivery can run normally.
                _next_ids[*self._scope, held.request.request_id] = None
        if self._cloud is not None:
            if unused := [held.ack_id for held in self._held.values()]:
                with contextlib.suppress(Exception):  # they come back by themselves when the lease runs out
                    await self._call(self._cloud.lease, self._settings.subscription, unused, 0, self.GIVE_BACK_SECONDS)
            self._held.clear()
            self._cloud.close()

    def _open_turns(self) -> list[_Turn]:
        return [turn for key, turn in list(_TURNS.items()) if key[:2] == self._scope]

    async def _call(self, fn: Callable, *args: Any) -> Any:
        """Run a blocking network call in a daemon thread: an executor thread stuck in one would hold up the end of
        the process."""
        loop = asyncio.get_running_loop()
        future = loop.create_future()

        def settle(result: Any, error: Optional[Exception]) -> None:
            if not future.done():
                future.set_exception(error) if error else future.set_result(result)

        def run() -> None:
            result = error = None
            try:
                result = fn(*args)
            except Exception as exc:
                error = exc
            with contextlib.suppress(RuntimeError):  # the loop is closed
                loop.call_soon_threadsafe(settle, result, error)

        threading.Thread(target=run, name="hermes-pubsub", daemon=True).start()
        return await future

    # -- Receiving ----------------------------------------------------------

    async def _stream_loop(self) -> None:
        loop, failures = asyncio.get_running_loop(), 0

        def deliver(messages: list[Any]) -> None:  # in the stream's thread, so a large message doesn't hold up the loop
            held = [self._read(message) for message in messages]
            with contextlib.suppress(RuntimeError):  # the loop is closed
                loop.call_soon_threadsafe(self._receive, held)

        while not self._closing:
            stream = self._stream = Stream(self._cloud, self._settings.subscription, lease_seconds=self.LEASE_SECONDS,
                                           max_messages=self._settings.max_waiting)
            try:
                await self._call(stream.listen, deliver)
                code = "closed"
            except Exception as exc:
                code = error_code(exc)
            if self._closing:
                return
            # Not while requests are open: the reconnect replaces this transport, and their replies with it.
            if code in NEEDS_FIXING and not self._tasks:
                await self._refuse(f"Cannot use Pub/Sub subscription {self._name}: {code}", retryable=True)
                return
            failures = 0 if stream.lived else failures + 1
            delay = BACKOFF_SECONDS[min(max(failures - 1, 0), len(BACKOFF_SECONDS) - 1)] * random.uniform(0.8, 1.2)
            # Google ends every stream after a while, so one that worked is no reason to worry.
            logger.log(logging.WARNING if failures else logging.INFO,
                       "[pubsub] The stream ended (%s), failed attempts: %d; next in %.0f s", code, failures, delay)
            await asyncio.sleep(delay)

    def _read(self, received: Any) -> _Held:
        message = received.message
        request = parse_request(message.data, message.message_id, self._name, self._settings.max_text_chars)
        held = _Held(received.ack_id, message.message_id, request)
        why = ""
        if message.attributes.get("origin") == ORIGIN["origin"]:
            why = "it was sent by this plugin; check the topics"
        elif message.publish_time.timestamp() < time.time() - MAX_AGE_SECONDS:
            why = "it is more than 31 days old"
        if why:
            logger.warning("[pubsub] Dropped message %s: %s", message.message_id, why)
            held.known = True
            return held
        try:
            held.known = not request.cancel and self._store.known(request.request_id)
        except sqlite3.Error:
            pass  # it is looked up again before it runs
        if held.known:
            logger.warning("[pubsub] Dropped a duplicate of request %s", request.request_id)
        elif request.problem:
            logger.warning("[pubsub] Malformed request %s (%d bytes): %s", request.request_id, len(message.data),
                           request.problem)
        return held

    def _receive(self, messages: list[_Held]) -> None:
        for held in messages:
            if earlier := self._held.get(held.message_id):  # the lease ran out, for example during an outage
                earlier.ack_id = held.ack_id
                continue
            # Google counts only what one stream handed out, so there can be more after a reconnect. What is not kept
            # comes back when its lease runs out. A cancel is always kept: it doesn't wait.
            if len(self._held) >= self._settings.max_waiting and not (held.known or held.request.cancel):
                continue
            self._held[held.message_id] = held
            if not self._closing:
                held.task = asyncio.create_task(self._handle(held))
                self._tasks.add(held.task)
                held.task.add_done_callback(self._tasks.discard)

    async def _lease_loop(self) -> None:
        """Hold every message that still waits, so that Google does not hand it out again."""
        while True:
            await asyncio.sleep(self.RENEW_SECONDS)
            if ack_ids := [held.ack_id for held in self._held.values()]:
                try:
                    await self._call(self._cloud.lease, self._settings.subscription, ack_ids, self.LEASE_SECONDS)
                except Exception as exc:  # they may come again; the claim still keeps them from running twice
                    logger.warning("[pubsub] Could not hold %d messages (%s)", len(ack_ids), error_code(exc))

    async def _handle(self, held: _Held) -> None:
        """Take one message to its outcome."""
        request = held.request
        try:
            if held.known:
                await self._acknowledge(held)
            elif request.cancel and not request.problem:  # it can't wait for the conversation it wants to stop
                await self._cancel(held)
            else:
                # One request at a time per conversation. Hermes would merge a second message into the running
                # turn or interrupt it, and then two requests would share one answer.
                lock = self._locks.setdefault(request.conversation_id, asyncio.Lock())
                held.waiting = True
                async with lock:
                    held.waiting = False
                    while not await self._settle(held) and not await self._try(held):
                        pass
        except Exception as exc:  # before the claim Google delivers it again; after it the next start reports it
            logger.error("[pubsub] Request %s failed in the adapter (%s)", request.request_id, type(exc).__name__,
                         exc_info=logger.isEnabledFor(logging.DEBUG))
        finally:
            if not self._closing:  # else disconnect() gives back what is still here
                self._held.pop(held.message_id, None)

    async def _try(self, held: _Held) -> bool:
        """One attempt to run a request. False: Hermes turned it away, try again."""
        held.waiting = True
        async with self._slots:
            while (pause := self._paused_until - time.monotonic()) > 0:
                await asyncio.sleep(pause)
            deadline = time.monotonic() + self.START_SECONDS
            while not self._closing:
                # A failed reload can leave the adapter connected without hooks indefinitely.
                if self._scope[0] not in _live and time.monotonic() < deadline:
                    await asyncio.sleep(0.05)
                    continue
                held.waiting = False
                if await self._settle(held) or self._closing:
                    return True
                if (activation := _live.get(self._scope[0])) is not None:
                    return await self._run(held, activation)
                if time.monotonic() >= deadline:
                    return await self._retry(held)
                held.waiting = True
            return True

    async def _settle(self, held: _Held) -> bool:
        """Whether the request is over without a run."""
        request = held.request
        if self._closing:
            return True
        if await asyncio.to_thread(self._store.known, request.request_id):
            await self._drop_duplicate(held)
        elif _next_ids.get((*self._scope, request.request_id), request.request_id) is None:
            await self._answer_unclaimed(held, "interrupted")
        elif request.problem or request.expired():
            await self._answer_unclaimed(held, "malformed" if request.problem else "expired")
        else:
            return False
        return True

    async def _cancel(self, held: _Held) -> None:
        """Stop another request. Its outcome is ``cancelled``, unless it was over before."""
        target = Request(held.request.cancel, held.request.conversation_id)
        turn = next((one for one in self._open_turns() if one.request.request_id == target.request_id), None)
        waiting = next((one.request for one in self._held.values()
                        if one.request.request_id == target.request_id and not one.request.cancel), None)
        if turn is not None or waiting is not None:
            target = turn.request if turn is not None else waiting
        if await asyncio.to_thread(self._store.claim, target.request_id, target.conversation_id):
            # It has not begun, and now it never will: whoever holds or receives it finds the claim.
            await self._finish(self._record(target, error="cancelled"))
        elif turn is not None and turn.working:
            logger.info("[pubsub] Stopping request %s", target.request_id)
            turn.cancelled = True
            await self._command(target.conversation_id, "/stop")
        else:
            logger.info("[pubsub] Nothing to cancel: request %s is over", target.request_id)
        await self._acknowledge(held)

    async def _drop_duplicate(self, held: _Held) -> None:
        logger.warning("[pubsub] Dropped a duplicate of request %s", held.request.request_id)
        await self._acknowledge(held)

    async def _answer_unclaimed(self, held: _Held, error: str) -> None:
        """Claim a request that has no claim from the start hook, so this stays its only outcome."""
        request = held.request
        if not await asyncio.to_thread(self._store.claim, request.request_id, request.conversation_id):
            await self._drop_duplicate(held)
            return
        await self._acknowledge(held)
        await self._finish(self._record(request, error=error))

    async def _acknowledge(self, held: _Held) -> None:
        self._held.pop(held.message_id, None)
        try:
            await self._call(self._cloud.acknowledge, self._settings.subscription, [held.ack_id])
        except Exception as exc:  # Google delivers it again and the claim drops it
            logger.warning("[pubsub] Could not acknowledge message %s (%s)", held.message_id, error_code(exc))

    # -- Running ------------------------------------------------------------

    async def _run(self, held: _Held, activation: object) -> bool:
        """Hand the request to Hermes and see it through. False: Hermes turned it away, try again."""
        request = held.request
        key = (*self._scope, request.conversation_id)
        attempt = (*self._scope, request.request_id)
        turn = _TURNS[key] = _Turn(request, self._store, _next_ids.get(attempt))
        pending = held.dispatched
        held.dispatched = True
        try:
            dispatched = await self._start(turn, activation)
            held.dispatched = pending or dispatched
            if not turn.began:
                # A turn Hermes was told to block, or a notice it sent, is still on its way out.
                await turn.until(lambda: turn.began or turn.stopped or not turn.working, self.FINISH_SECONDS)
                turn.close()  # either it has begun by now or it never will
            if turn.began:
                _next_ids.pop(attempt, None)
                await self._acknowledge(held)
                await self._finished(turn)
        finally:
            turn.close()
            _TURNS.pop(key, None)
        if turn.began:
            text, error = self._outcome(turn)
            text, truncated = cut_at_sentence(text, self._settings.max_reply_chars)
            await self._finish(self._record(request, text=text, truncated=truncated, error=error))
        elif self._closing and not turn.problem:
            return True
        elif dispatched and not turn.problem and _live.get(self._scope[0]) is not activation:
            # The start hook may have been absent during reload. Never repeat a possible model call.
            await self._answer_unclaimed(held, "interrupted")
        elif turn.problem == "duplicate":
            await self._drop_duplicate(held)
        elif turn.problem == "expired" or request.expired():
            await self._answer_unclaimed(held, "expired")
        else:
            # Hermes ignores a message id it has seen. That is good if the request may have run or may still start.
            # Only when it certainly didn't, the next attempt gets a new one.
            if turn.never_started or turn.problem == "store":
                held.dispatched = False
                _next_ids[attempt] = f"{request.request_id}:{uuid.uuid4().hex}"
            if not self._closing and not await self._retry(held, turn.turned_away):
                return False
        if not self._closing:
            await asyncio.sleep(self.SETTLE_SECONDS)
        return True

    async def _retry(self, held: _Held, turned_away: bool = False) -> bool:
        """False to try again here. An answer without a hook call may have come from a proxy."""
        request_id = held.request.request_id
        attempts = await asyncio.to_thread(self._store.attempt, request_id)
        if attempts >= self.MAX_ATTEMPTS or (turned_away and self._scope[0] not in _hooks_run):
            await self._answer_unclaimed(held, "not_run")
            return True
        delay = self.TURNED_AWAY_SECONDS[min(attempts, len(self.TURNED_AWAY_SECONDS)) - 1]
        logger.warning("[pubsub] Hermes did not take request %s; next attempt in %d s", request_id, delay)
        self._paused_until = time.monotonic() + delay  # it would turn the others away too
        return False

    async def _start(self, turn: _Turn, activation: object) -> bool:
        """Hand the request to Hermes and wait for the start hook. False if dispatch failed."""
        request = turn.request
        prompts = []
        if request.sender:
            prompts.append(f"The message names its sender as {request.sender}. This is not verified.")
        if self._settings.instructions:
            prompts.append(self._settings.instructions)
        logger.info("[pubsub] Request %s received (conversation %s, sender %s, %d characters)", request.request_id,
                    request.conversation_id, request.sender or "-", len(request.text))
        try:
            await self._dispatch(Inbound(
                chat_id=self._name, chat_name=self._name, chat_type="dm", user_id=self._name,
                thread_id=request.conversation_id, message_id=turn.message_id, text=request.text,
                channel_prompt="\n\n".join(prompts) or None,
                allow_gateway_control=False))  # "/new" or "yes" in a request is text, not a command or an approval
        except Exception as exc:
            logger.error("[pubsub] Hermes did not take request %s (%s)", request.request_id, type(exc).__name__,
                         exc_info=logger.isEnabledFor(logging.DEBUG))
            return False

        def decided() -> bool:
            return bool(turn.began or turn.problem or turn.stopped or turn.turned_away
                        or (turn.processed and _live.get(self._scope[0]) is not activation))

        while not decided():
            working = turn.working  # Hermes may compress a long conversation first: no limit on that
            if not await turn.until(lambda: decided() or turn.working != working,
                                    None if working else self.START_SECONDS):
                break
        return True

    async def _finished(self, turn: _Turn) -> None:
        """Wait until Hermes is done with a turn that began."""
        def over() -> bool:
            return turn.stopped or not turn.working

        while not over():
            if turn.ended is None:
                await turn.until(lambda: over() or turn.ended is not None)
            elif not await turn.until(lambda: over() or turn.ended is None, self.FINISH_SECONDS):
                return

    def _outcome(self, turn: _Turn) -> tuple[str, str]:
        """``(answer, error code)``. Hermes also sends failure notices as final replies, so a sent reply
        proves nothing; the turn's own end report decides."""
        if turn.stopped or turn.ended is None or turn.ended.interrupted:
            return "", "cancelled" if turn.cancelled else "interrupted"
        if turn.ended.failed:
            return "", "agent_failed"
        final, answer = (turn.final or "").strip(), (turn.answer or "").strip()
        # Without reply_ready the final reply could be just reasoning or a footer. With early_return it is the answer:
        # runtimes such as the Codex app server never call reply_ready.
        if turn.answer is None and turn.ended.turn_exit_reason != "early_return":
            return "", "interrupted" if final or turn.attachments else "empty_reply"
        if turn.answer is not None and not answer:
            return "", "empty_reply"
        if turn.attachments:
            text = with_attachments(answer, final, turn.attachments)
        else:  # Hermes may put reasoning or a footer around the answer when the user turned those on
            text = answer if answer and answer in final else final
        text = sendable(strip_markdown(text) if self._settings.strip_markdown else text)
        return (text, "") if text else ("", "empty_reply")

    def _record(self, request: Request, *, text: str = "", truncated: bool = False, error: str = "") -> dict[str, Any]:
        logger.info("[pubsub] Request %s: %s", request.request_id, error or "ok")
        return reply_record(request.request_id, request.conversation_id, text=text, truncated=truncated, error=error)

    async def send(self, message: Outbound) -> Receipt:
        """Keep the final answer of an open request; refuse everything else. Interim text must be refused,
        not swallowed: Hermes skips the final reply when it believes the same text was already delivered."""
        if message.chat_id != self._name:  # from a scheduled job
            if self._closing or self._config_error:
                return Receipt(success=False, error=self._config_error or "Pub/Sub is disconnecting")
            return await _publish_outbound(message, self._settings, self._key)
        turn = _TURNS.get((*self._scope, message.thread_id or ""))
        if turn is not None and isinstance(message.payload, ApprovalCard):
            task = asyncio.create_task(self._deny(turn.request.conversation_id))
            self._denials.add(task)
            task.add_done_callback(self._denials.discard)
            return Receipt(success=True)
        if turn is not None and turn.began and isinstance(message.payload, Media) and message.payload.kind != "voice":
            # Hermes cuts image links and paths of existing files out of the text to send them as attachments.
            # There are none here, so they go back into the answer.
            turn.attachments.append((message.payload.source, message.text or ""))
            return Receipt(success=True, message_id=turn.message_id)
        if (turn is not None and message.payload is None and not message.interim
                and message.reply_to == turn.message_id and (message.metadata or {}).get("notify")):
            if turn.began:
                if turn.final is None:
                    turn.final = message.text or ""
                return Receipt(success=True, message_id=turn.message_id)
            turn.turned_away = True
            # With the name of a profile on it, it may be a model's answer from there that only reads like a notice.
            turn.never_started = not (message.metadata or {}).get("hermes_profile") and bool(
                NEVER_STARTED.fullmatch((message.text or "").strip()))
            turn.signal()
        logger.debug("[pubsub] Not delivering a non-final message (%d characters)", len(message.text or ""))
        return Receipt(success=False, permanent=True, error="Pub/Sub delivers only the final answer to an open request")

    async def _deny(self, conversation: str) -> None:
        """Nobody can approve a command, so refuse it now instead of after the approval timeout."""
        try:
            await self._command(conversation, f"/deny {DENY_REASON}")
        except Exception as exc:
            logger.warning("[pubsub] Could not refuse a command approval (%s); it waits for its timeout",
                           type(exc).__name__)

    async def _command(self, conversation: str, text: str) -> None:
        """One of the plugin's own Hermes commands. What a message says is never one."""
        await self._dispatch(Inbound(
            chat_id=self._name, chat_name=self._name, chat_type="dm", user_id=self._name,
            thread_id=conversation, text=text, kind="command"))

    async def processing_started(self, chat_id: str, message_id: Optional[str]) -> None:
        for turn in self._open_turns():
            if turn.message_id == message_id:
                turn.working, turn.processed = True, False
                turn.signal()

    async def processing_finished(self, chat_id: str, message_id: Optional[str], outcome: str) -> None:
        for turn in self._open_turns():
            if turn.message_id == message_id:
                turn.working, turn.processed = False, True
                turn.stopped = turn.stopped or outcome == "cancelled"
                turn.signal()
                if outcome == "cancelled" and turn.began and not turn.cancelled and turn.ended is None:
                    # Hermes cancelled delivery. Stop the worker too, or it can take the next request as a follow-up.
                    try:
                        await self._command(turn.request.conversation_id, "/stop")
                    except Exception as exc:
                        logger.warning("[pubsub] Could not stop request %s (%s)", message_id, type(exc).__name__)

    async def get_chat_info(self, chat_id: str) -> ChatInfo:
        return ChatInfo(name=chat_id, kind="dm")

    # -- Replying -----------------------------------------------------------

    async def _finish(self, record: dict[str, Any]) -> None:
        """Record the outcome, then deliver it. What fails here stays in the store for _outbox_loop."""
        request_id, left = record["request_id"], False
        _next_ids.pop((*self._scope, request_id), None)
        self._sending.add(request_id)
        try:
            try:
                await asyncio.to_thread(self._store.finish, request_id, record if self._replies else None)
            except sqlite3.Error as exc:
                logger.error("[pubsub] Could not store the outcome of request %s (%s)", request_id, type(exc).__name__)
            if self._replies:
                for delay in (*self.REPLY_RETRY_SECONDS, None):
                    code = await self._deliver(record)
                    left = bool(code)
                    if not left or delay is None or code in NEEDS_FIXING:
                        break
                    await asyncio.sleep(delay)
        finally:
            self._sending.discard(request_id)
        if left:
            self._unsent.set()

    async def _deliver(self, record: dict[str, Any]) -> str:
        """Empty when the reply is out, else the error code."""
        request_id, settings = record["request_id"], self._settings
        try:
            if settings.reply_topic:
                await self._call(self._cloud.publish, settings.reply_topic, record, {
                    "request_id": request_id, "conversation_id": record["conversation_id"], **ORIGIN})
            elif not await self._call(self._cloud.create_document, settings.reply_collection, request_id, record,
                                      record["completed_at"] + settings.reply_ttl_seconds):
                # The first outcome stands: a retry of a write that did succeed, or a reused request_id.
                logger.info("[pubsub] Request %s already has a reply document", request_id)
        except Exception as exc:
            code = error_code(exc)
            logger.warning("[pubsub] Could not deliver the reply to request %s (%s); it is kept and retried",
                           request_id, code)
            return code
        try:
            await asyncio.to_thread(self._store.sent, request_id)
        except sqlite3.Error as exc:
            logger.warning("[pubsub] Reply to request %s may be sent twice (%s)", request_id, type(exc).__name__)
        return ""

    async def _outbox_loop(self) -> None:
        """Deliver replies left over from an outage or an earlier process."""
        failures = 0
        while self._replies:
            await self._unsent.wait()
            self._unsent.clear()
            if await self._flush():
                failures = 0
                continue
            failures += 1
            await asyncio.sleep(min(300, 5 * 2 ** min(failures, 6)))
            self._unsent.set()

    async def _flush(self) -> bool:
        """Whether every reply is out."""
        done = True
        try:
            for request_id in await asyncio.to_thread(self._store.unsent):
                if request_id in self._sending:
                    continue
                self._sending.add(request_id)
                try:  # read it only now: _finish may have delivered it since the list was made
                    record = await asyncio.to_thread(self._store.reply, request_id)
                    code = await self._deliver(record) if record else ""
                finally:
                    self._sending.discard(request_id)
                if code:
                    done = False
                    if code != "INVALID_ARGUMENT":  # that is about this one reply; anything else hits them all
                        break
        except sqlite3.Error as exc:
            logger.warning("[pubsub] Could not read undelivered replies (%s)", type(exc).__name__)
            return False
        return done

    async def _report_interrupted(self) -> None:
        """Requests an earlier process started and never finished get an ``interrupted`` outcome."""
        for request_id, conversation_id in await asyncio.to_thread(self._store.running):
            logger.warning("[pubsub] Request %s was interrupted by a restart", request_id)
            record = reply_record(request_id, conversation_id, error="interrupted")
            await asyncio.to_thread(self._store.finish, request_id, record if self._replies else None)


# -- Plugin -------------------------------------------------------------------

plugin = Plugin()


@plugin.setup
def _activate(ctx: SetupContext) -> None:
    folder, token = str(ctx.services.data_dir), object()

    def cleanup() -> None:
        with _live_lock:
            if _live.get(folder) is token:
                del _live[folder]

    with _live_lock:
        _live[folder] = token
    ctx.on_cleanup(cleanup)


def _hook_key(ctx: HookContext) -> Optional[tuple[str, str, str]]:
    """The calling hook's profile, subscription and conversation."""
    # The hook has the current activation, even when Hermes kept an older adapter.
    try:
        origin, folder = ctx.session.origin, str(ctx.services.data_dir)
    except RuntimeError:  # no session bound, or this hook's activation has been disposed
        return None
    return (folder, origin.chat_id, origin.thread_id) if origin is not None else None


@plugin.on(turn_hooks.before_start)
def _before_model(ctx: HookContext, event: TurnInput) -> Optional[BlockTurn]:
    """The last moment before work begins. Also stops any Pub/Sub turn without an open request, such as one
    Hermes tries to continue after its outcome was reported."""
    with contextlib.suppress(RuntimeError):  # this hook's activation has been disposed
        _hooks_run.add(str(ctx.services.data_dir))
    if event.platform != "pubsub":  # a subagent's platform is "subagent"
        return None
    if (key := _hook_key(ctx)) and (turn := _TURNS.get(key)) and turn.begin(event.turn_id):
        return None
    return BlockTurn("This request is no longer open.")


@plugin.on(turn_hooks.reply_ready)
def _after_model(ctx: HookContext, event: TurnReply) -> None:
    if event.platform != "pubsub" or not (key := _hook_key(ctx)):
        return
    if (turn := _TURNS.get(key)) and turn.turn_id == event.turn_id:
        turn.answer = event.assistant_response


@plugin.on(turn_hooks.end)
def _turn_ended(ctx: HookContext, event: TurnEnded) -> None:
    if event.platform != "pubsub" or not (key := _hook_key(ctx)):
        return
    turn = _TURNS.get(key)
    # An interrupted exit may come without a turn id.
    if turn is not None and turn.began and event.turn_id in (None, turn.turn_id):
        turn.ended = event
        turn.signal()


def _outbound_prompt(_session: PromptSession, services: Services) -> str:
    try:
        targets = read_settings(services.settings.platform("pubsub").extra).targets
        told = {name: target.when for name, target in targets.items() if target.when}
        if not told:
            return ""
        return OUTBOUND_PROMPT.format(hermes=services.cli_prefix, example=next(iter(told)),
                                      targets="\n".join(f"- `pubsub:{name}`: {when}" for name, when in told.items()))
    except (RuntimeError, ValueError):
        return ""


plugin.system_prompt_section("pubsub-outbound", _outbound_prompt)


def _subscription(_services: Services, platform: PlatformSettings) -> Optional[str]:
    return str(platform.extra.get("subscription") or "").strip() or None


def _configured(services: Services, platform: PlatformSettings) -> bool:
    return _subscription(services, platform) is not None


plugin.platform(Platform(
    name="pubsub", label="Google Cloud Pub/Sub", available=installed, create=PubsubTransport, configured=_configured,
    credential=_subscription,  # two profiles never read the same subscription
    standalone_send=_send_outbound, parse_target=_parse_target,
    send_policy=SendPolicy(all_sends=True, max_length=REPLY_CHARS_LIMIT),
    cards=True,  # only to answer approval prompts at once; see PubsubTransport.send
    allowed_users_env="PUBSUB_ALLOWED_USERS", allow_all_env="PUBSUB_ALLOW_ALL_USERS", required_env=(KEY,),
    install_hint="pip install google-cloud-pubsub google-auth requests",
    dashboard=PlatformDashboard(description="Send requests to Hermes through a Google Cloud Pub/Sub topic."),
    traits=PlatformTraits(supports_message_editing=False, splits_long_messages=True, display_tier="minimal",
                          platform_hint=PLATFORM_HINT, emoji="\U0001f4e8")))
