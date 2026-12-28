# hermes-pubsub

A Google Cloud Pub/Sub platform plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent). It reads one
subscription, runs each message as an agent turn and, if you want one, writes the outcome to a reply topic or a Firestore
collection. The agent can also [publish messages of its own](#messages-of-its-own). The gateway only makes outbound connections,
and no model runs while nothing arrives.

Anything that can publish to a topic can then talk to your agent, without opening a port at home: a script, a web app, a
Cloud Scheduler job, a workflow, another agent.

It is built on the Hermes plugin SDK (`hermes_sdk`) and needs Hermes 1.1.0 or later. Every push is tested on Hermes 1.1.0 and 1.1.2.
If you are on AWS, [hermes-sqs](https://github.com/aiordanescu/hermes-sqs) does the same with SQS and takes the same messages.

## Install

If you already have 0.1.0 or 0.1.1, [update while idle](#plugin-updates). A waiting request can run twice.

```sh
hermes plugins install aiordanescu/hermes-pubsub/pubsub
hermes plugins enable pubsub-platform
```

`install` asks for the [key](#google-cloud) and stores it in the `.env` of your Hermes home. The name to enable is
`pubsub-platform`. Then allow the subscription in the same `.env`, by its short name:

```sh
PUBSUB_ALLOWED_USERS=hermes-requests
```

and describe the rest in `config.yaml`:

```yaml
platforms:
  pubsub:
    enabled: true
    extra:
      subscription: projects/my-project/subscriptions/hermes-requests
      reply_topic: projects/my-project/topics/hermes-replies
```

Restart the gateway. `Listening on subscription hermes-requests, replies go to topic hermes-replies` in its log means it works.

## Google Cloud

These commands make everything the plugin needs. Choose your own project; a separate one keeps the key away from your other
things.

```sh
P=my-project
gcloud services enable pubsub.googleapis.com iam.googleapis.com --project $P
gcloud pubsub topics create hermes-requests hermes-replies --project $P
gcloud pubsub subscriptions create hermes-requests --topic hermes-requests --expiration-period never \
  --ack-deadline 30 --project $P

gcloud iam service-accounts create hermes-gateway --project $P
A=serviceAccount:hermes-gateway@$P.iam.gserviceaccount.com
for role in subscriber viewer; do
  gcloud pubsub subscriptions add-iam-policy-binding hermes-requests --member $A --role roles/pubsub.$role --project $P
done
gcloud pubsub topics add-iam-policy-binding hermes-replies --member $A --role roles/pubsub.publisher --project $P

gcloud iam service-accounts keys create key.json --iam-account hermes-gateway@$P.iam.gserviceaccount.com
python3 -c 'import json; print(json.dumps(json.load(open("key.json"))))'   # on one line, for PUBSUB_SERVICE_ACCOUNT_JSON
rm key.json
```

- **`--expiration-period never` matters.** By default Google deletes a subscription that nobody used for 31 days, with
  everything in it. The plugin warns at the start when yours can expire.
- `viewer` on the subscription lets the plugin look at its settings, for that warning and a few other checks. It works without.
- Google blocks service account keys in many organizations made since May 2024 (`iam.disableServiceAccountKeyCreation`). An
  administrator can make an exception for one project.
- The subscription must be a pull subscription. Exactly-once delivery and message ordering are not needed.

### Firestore for replies

A reply topic is simple when one program reads all answers. When a caller waits for one specific answer, a Firestore document is
often easier: its name is the `request_id`.

```sh
gcloud services enable firestore.googleapis.com --project $P
gcloud firestore databases create --location nam5 --project $P   # choose the location near you
gcloud iam roles create hermesReplyWriter --permissions datastore.entities.create,datastore.databases.get --project $P
gcloud projects add-iam-policy-binding $P --member $A --role projects/$P/roles/hermesReplyWriter --condition None
gcloud firestore fields ttls update ttl --collection-group hermes-replies --enable-ttl --project $P   # needs billing
```

```yaml
      reply_collection: projects/my-project/databases/(default)/documents/hermes-replies
```

With this role the key can add documents, but not read, change or delete any. Firestore has no rights per collection, so the
key can add them anywhere in that project's databases. Without the last command, which needs a project with billing, old replies stay
until you delete them.

## Configuration

One secret and two switches in `.env`:

| Variable | Meaning |
| --- | --- |
| `PUBSUB_SERVICE_ACCOUNT_JSON` | Required. The key itself, as JSON on one line, not a path |
| `PUBSUB_ALLOWED_USERS` | Required. Short names of the subscriptions that may talk to the agent |
| `PUBSUB_ALLOW_ALL_USERS` | `true` skips that check |

Everything else is in `config.yaml` under `platforms.pubsub.extra`. There are no defaults that name a project or a topic. An
unknown setting is an error, so a typo can't switch off a limit without a word.

| Setting | Default | Meaning |
| --- | --- | --- |
| `subscription` | required | `projects/P/subscriptions/S` |
| `reply_topic` | none | Publish outcomes to `projects/P/topics/T` |
| `reply_collection` | none | Or write them to `projects/P/databases/(default)/documents/C` (not both) |
| `reply_ttl_seconds` | `86400` | Lifetime of a Firestore reply |
| `targets` | none | Topics for [messages of its own](#messages-of-its-own) |
| `instructions` | none | What to tell the agent with every request, such as "Answer in one short sentence." |
| `strip_markdown` | `false` | Take markdown out of what is sent |
| `max_concurrency` | `4` | Requests that run at once (1-50) |
| `max_waiting` | `100` | Messages kept here before they run (1-1000); the rest waits at Google |
| `max_text_chars` | `32000` | Longer requests are `malformed` (up to 1,000,000) |
| `max_reply_chars` | `60000` | Longer answers are cut at a sentence end (up to 250,000) |
| `endpoint` | `pubsub.googleapis.com` | Pub/Sub host name only. See the four forms below. |

Use the global default, a [locational or regional endpoint](https://cloud.google.com/pubsub/docs/reference/service_apis_overview)
such as `us-east1-pubsub.googleapis.com` or `pubsub.us-east1.rep.googleapis.com`, or a
[Private Service Connect endpoint](https://cloud.google.com/vpc/docs/configure-private-service-connect-apis)
such as `pubsub-vpc1.p.googleapis.com`. Use the DNS name without a scheme, port or path.

With no reply target the plugin is one-way: the agent acts and nothing is sent back.

### A model of its own

Requests from Pub/Sub can use another model than the rest of the gateway. Use the subscription's short name, or a
`conversation_id` for one conversation:

```yaml
platforms:
  pubsub:
    channel_overrides:
      hermes-requests:
        provider: <provider>
        model: <model>
```

## Request

The message data is plain text, or a JSON object. Data whose first character is `{` must be valid JSON.

```sh
gcloud pubsub topics publish hermes-requests --project $P \
  --message '{"text": "What is on my calendar tomorrow?", "request_id": "first-1"}'
```

```json
{
  "text": "What is on my calendar tomorrow?",
  "request_id": "5f0c1c1e-0001",
  "conversation_id": "kitchen",
  "sender": "web-form",
  "expires_at": 1798144200
}
```

| Field | Allowed | If missing |
| --- | --- | --- |
| `text` | 1 to `max_text_chars` characters | malformed |
| `request_id` | 1-128 characters `A-Z a-z 0-9 . _ @ = + -`, but not `.`, `..` or `__x__` | the Pub/Sub message id |
| `conversation_id` | 1-128 of the same characters | the subscription's short name, so all such messages share one conversation |
| `sender` | same, plus `:` and `/` | none |
| `expires_at` | epoch seconds, or ISO 8601 with a UTC offset | never expires |

Unknown fields make a message malformed, so a misspelled `expires_at` can't turn into a request that never expires.
Text such as `/new` or `yes` is only text, never a Hermes command or an approval. Message attributes are ignored.

Set your own `request_id` whenever you want a reply, and never reuse one: a second message with the same id is dropped,
whatever it says.

Events that Google publishes itself, for example from Cloud Storage, are JSON in another format, so they are `malformed`. Cloud
Scheduler works, because it sends the text you give it.

### Cancel

To stop a request, put its `request_id` in `cancel`, with the same `conversation_id` and no `text`:

```json
{"cancel": "5f0c1c1e-0001", "conversation_id": "kitchen"}
```

A cancel can arrive even before the request. It prevents a waiting request from starting, with one
[exception during reload](#plugin-updates). A running turn stops the way Hermes' `/stop` does, including the commands
and subagents it started. What the agent already did stays done. The request's outcome is then
`cancelled`; if it was over before, its outcome stays as it is. The cancel message has no outcome of its own.

A cancel doesn't wait behind other requests, unless `max_waiting` messages are already here. Then Google keeps it back too.

## Reply

```json
{
  "request_id": "5f0c1c1e-0001",
  "conversation_id": "kitchen",
  "status": "ok",
  "text": "You have one meeting, at ten.",
  "truncated": false,
  "error": null,
  "completed_at": 1798144171
}
```

On a reply topic this is the message data, and `request_id` and `conversation_id` are also attributes. A subscription can filter
on them, so callers don't get each other's answers. Create it before you ask:

```sh
gcloud pubsub subscriptions create kitchen-answers --topic hermes-replies \
  --message-filter 'attributes.conversation_id = "kitchen"'
```

In Firestore these are the fields of the document, plus a timestamp `ttl` (`completed_at` plus the lifetime). Google deletes expired
documents up to a day late.

[examples/ask.py](examples/ask.py) asks a question and waits for the answer, with either of the two. It needs only Python and an
access token that you give it. Its timeout includes setup. If time runs out before it sends the question, it stops.
If publishing is uncertain, the reply times out, or you press Ctrl+C while publishing or waiting for the answer, it tries
to cancel the question and reports any failure. Cleanup can take longer.

`status` is `ok`, `expired` or `error`. When it isn't `ok`, `text` is empty and `error` is
`{"code": "...", "message": "..."}` with a fixed message:

| Code | Meaning | Did the agent act? |
| --- | --- | --- |
| `malformed` | The request was not valid | No |
| `expired` | It expired before work began | No, with [two exceptions](#limits) |
| `not_run` | Hermes did not run it | No, with [two exceptions](#limits) |
| `agent_failed` | The turn failed, for example a provider error | Maybe |
| `interrupted` | The turn was stopped or the plugin could not confirm how it ended | Maybe |
| `cancelled` | A `cancel` message stopped it | Maybe |
| `empty_reply` | The agent finished without an answer | Maybe |

Only the final answer is returned. Progress notes, tool output, commentary, questions and approval prompts are not. A
question or approval request is refused at once, because nobody can answer it. Attachments can't be returned; file
paths and image links stay in the text.

## Messages of its own

Under `targets` you name topics that the agent can publish to without being asked something first:

```yaml
      targets:
        news:
          topic: projects/my-project/topics/hermes-news
          when: For what can wait. They read it when they like.
        alarm:
          topic: projects/my-project/topics/hermes-alarm
```

Each one works as `pubsub:<name>` wherever Hermes takes a delivery target: in a chat, in a scheduled job, or from a script.
A script needs neither the model nor a running gateway:

```sh
hermes send --to pubsub:news "The backup is done."
hermes cron create --name disk --script disk-check.sh --no-agent --deliver pubsub:alarm "0 * * * *"
```

`when` tells the agent what a target is for, in the system prompt of every new conversation. Without it the agent isn't told that the
target exists. The key needs the role Pub/Sub Publisher on these topics.

The message data, with `kind` also as an attribute:

```json
{
  "id": "0f8f1c5e9d3b4a86a1f2c7b0d4e5f601",
  "kind": "news",
  "text": "The backup is done.",
  "truncated": false,
  "created_at": 1798144171
}
```

Pub/Sub can deliver a message twice, so use `id` to tell. `strip_markdown` and `max_reply_chars` apply here too. Attachments
are refused. Everything the plugin publishes has the attribute `origin` = `hermes-pubsub`. A request with it is dropped, so that a
mix-up of topics can't make the agent talk to itself.

## What is guaranteed

These guarantees have [exceptions during plugin updates](#plugin-updates).

- **At most one run per `request_id`.** The plugin records the id in a local SQLite file right before the first model call and
  never starts it again, also after a restart. It is kept for 32 days, and a message published more than 31 days ago is dropped,
  which is as long as Google can keep or replay one. The file is `requests.db` under `~/.hermes/plugin-data/`. If you
  delete it, or run two gateways with different Hermes homes on one subscription, this guarantee is gone.
- **Expiry.** `expires_at` is checked when its turn comes and again right before the first model call. It limits when
  work may start, not how long it takes.
- **One at a time per conversation**, in the order of arrival. Different conversations run side by side. Pub/Sub itself doesn't
  promise to deliver in the order you published.
- **One outcome per request.** Firestore keeps the first one. A reply topic can get the same outcome twice if the
  connection breaks at the wrong moment.

What happens to a message:

1. It arrives over an open stream and is held, so that Google doesn't hand it out again while it waits for its conversation.
2. When its turn comes, Hermes gets it. Right before the first model call it is recorded, and then acknowledged.
   Malformed and expired ones are recorded and acknowledged too, so they never loop.
3. The agent runs, then the outcome is stored locally and delivered. A failed delivery is retried until it works.

If Hermes turns the message away before step 2 is done, for example while it is paused or at its session limit, the plugin tries
again after 5 to 60 seconds. After 8 attempts the outcome is `not_run`. In two cases the message gets no second chance:

- The gateway hasn't run a turn in this profile since it started. Then the outcome is `not_run` at once, because an answer from another
  Hermes (proxy mode) looks just like a notice.
- Hermes ignores the new attempts. It does so after some other notices, such as the one for maintenance, and at the session
  limit in a profile that isn't the gateway's main one.

If the subscription has a dead-letter topic, note that Google counts deliveries, and only a disconnect or an outage causes a
new one here.

If the gateway crashes:

- **Before it is recorded:** Google delivers the message again after up to 30 seconds and it runs normally, unless it expired.
- **During the turn:** the turn is lost, not repeated. The next start reports `interrupted`. Some of the work may be done.
- **After the turn:** the stored outcome is delivered at the next start.

Google errors: outages are retried with growing pauses of up to a minute. A bad key, missing rights and a missing subscription or
reply topic show up as the platform's error state, and Hermes keeps trying to reconnect. Missing rights on Firestore only show up in the
log, at the first reply.

### Plugin updates

On a clean stop or an update, running turns have `agent.restart_drain_timeout` seconds to finish. The default is 0,
so by default Hermes cuts them short and the plugin reports `interrupted`. During an update the old adapter can still
answer waiting requests while it drains. It returns the rest to Google for the new version. A message in transit can
take up to 30 seconds to come back. If Hermes already accepted it but its turn never started, the new adapter reports
`interrupted` on redelivery in the same process.

**Update from 0.1.0 or 0.1.1 while idle.** The new adapter reports a running request as `interrupted`, but its old
worker can keep running. A request waiting behind it in the same conversation can run twice and get its reply
minutes late. The same can happen to the next request if you disable the plugin during a turn and enable it
again before that turn ends. Wait for the turn to finish first.

Reloading another plugin leaves this adapter running. During any plugin reload Hermes briefly removes the hooks.
A turn starting in that gap can miss the final check for expiry and cancellation. The plugin reports `interrupted`
even though the turn may have run. If the gateway also stops or crashes during that turn, it can run again.

## Limits

- It doesn't work in Hermes' proxy mode, where it can't tell an answer from a failure. With `GATEWAY_PROXY_URL` it refuses to
  start. It can't see `gateway.proxy_url` in `config.yaml`; there requests end as `not_run` or `expired`, although they may
  have run. The same goes for a route (`gateway.profile_routes`) to another profile.
- Reasoning and the runtime footer, if you turned them on for display, are left out of the reply. The plugin can't tell them
  apart from an answer that Hermes changed, for example to hide a secret or to take out the address of an image or the path
  of a file, or when the model runs through the Codex app server. Then they come along. An empty answer from the Codex app
  server arrives as Hermes' own notice.
- A request has one answer and nothing after it. Background tasks can't report back to it; for later news, use
  [a message of its own](#messages-of-its-own).
- One subscription per Hermes profile.
- Leave `plugins.isolation` at its default, `in_process`. With `host`, requests go unanswered once Hermes has reloaded its
  plugins, until the gateway restarts.
- Hermes waits for subagents within the turn, unless you turned on `display.interim_assistant_messages` for everything. Then
  turn it off for this platform, or the answer is only "I started a subagent":

  ```yaml
  display:
    platforms:
      pubsub:
        interim_assistant_messages: false
  ```

## Security

**Whoever may publish to the request topic may talk to the agent, with all of its tools.** Limit `roles/pubsub.publisher` on it,
also on the level of the project. `PUBSUB_ALLOWED_USERS` holds subscription names, not people. `sender` is not verified and grants
nothing; the agent is told so.

**Only the profile's own key is used.** The plugin never signs in with what it finds on the host: not
`GOOGLE_APPLICATION_CREDENTIALS`, a `gcloud` login or a metadata server. Without its own key it refuses to connect and to send.
Only a service account key is accepted, because other Google credential files can name commands to run and addresses to ask.

The plugin uses `google-auth` only to sign a separate one-hour token for each service. It contacts no token server
or IAM endpoint and takes no login from `~/.netrc`. Importing the Pub/Sub message types can still make Google's library read
`~/.config/gcloud/certificate_config.json` (or the path set through `GOOGLE_API_CERTIFICATE_CONFIG` or gcloud) to choose
an unused IAM address. It opens neither the client certificate nor the key named there.

**Network.** The plugin connects to `pubsub.googleapis.com` or the locational, regional or Private Service Connect
Pub/Sub host in [the settings](#configuration). Only Firestore replies go to `firestore.googleapis.com`. The plugin
opens its own encrypted channel so `PUBSUB_EMULATOR_HOST` cannot redirect it or disable authentication.
The machine's proxies, CA bundles and TLS key logging settings still apply.

The plugin logs ids, sender labels and lengths, never message text. Hermes itself logs the start of each message at INFO, as it does
for every platform. `requests.db` holds an answer only until it is delivered.

## Tests

No test can reach Google: Pub/Sub and Firestore are [stand-ins](tests/fake_google.py) on `127.0.0.1`, with throwaway keys.
The plugin uses its usual Google host names through a local proxy that leads to the stand-ins.

```sh
uv run pytest
```

That covers the message format, the settings and the store, and skips the rest, which needs Hermes. To run everything, use a
Hermes source checkout:

```sh
cd /path/to/hermes-agent
export HERMES_HOME=$(mktemp -d)
uv run --extra google-chat --with pytest --with pytest-xdist \
  python -m pytest -n 4 --dist worksteal /path/to/hermes-pubsub/tests
```

The gateway tests start real `hermes gateway run` processes in temporary homes. Only the model endpoint and Google are fake.
With `EMULATOR_PORT` set, five more tests run against [Google's emulator](https://docs.cloud.google.com/pubsub/docs/emulator), as
they do in [GitHub Actions](.github/workflows/tests.yml).

## License

MIT
