# Google Cloud Pub/Sub for Hermes

Anything that can publish to a Google Cloud Pub/Sub topic can talk to your Hermes agent. The plugin reads one subscription, runs
each message as an agent turn and, if you want the answer, publishes it to a reply topic or writes it to Firestore. The gateway only
makes outbound connections, and no model runs while nothing arrives.

- **At most one run per request**, also after a redelivery or a crash.
- **Stale requests are dropped** once their `expires_at` has passed. Both have
  [rare exceptions](https://github.com/aiordanescu/hermes-pubsub#plugin-updates) while Hermes updates or reloads plugins.
- **A request can be cancelled**, also while the agent works on it.
- **Separate conversations** by `conversation_id`, side by side.
- **A model of its own** for these requests, if you want one.
- **Messages from the agent**, too: name your topics under `targets`, and `pubsub:<name>` works in a chat, in a scheduled job and
  with `hermes send`.

## Set up

Create a topic with a pull subscription that never expires, a reply topic, and a service account that may do only what is needed. The
[full documentation](https://github.com/aiordanescu/hermes-pubsub#google-cloud) has the commands.

In the `.env` file of your Hermes home:

```sh
PUBSUB_SERVICE_ACCOUNT_JSON='{"type": "service_account", ...}'   # the key itself on one line, not a path
PUBSUB_ALLOWED_USERS=hermes-requests
```

In `config.yaml`:

```yaml
platforms:
  pubsub:
    enabled: true
    extra:
      subscription: projects/my-project/subscriptions/hermes-requests
      reply_topic: projects/my-project/topics/hermes-replies
```

Restart the gateway and send a message:

```sh
gcloud pubsub topics publish hermes-requests --project my-project \
  --message '{"text": "What is on my calendar tomorrow?", "request_id": "first-1"}'
```

All settings, the message format and the exact guarantees are in the
[full documentation](https://github.com/aiordanescu/hermes-pubsub#readme).

## Before you install

- **Whoever may publish to the topic can use the agent, with all of its tools.** Limit who has Pub/Sub Publisher on it.
- **Your messages and the answers pass through your Google Cloud project**, which Google may charge for.
- The plugin signs its own tokens with this Hermes profile's service account key. Without it the plugin refuses to connect
  and to send. It never uses the host's Google login or `~/.netrc`.
- When the Pub/Sub message types load, Google's library may read `~/.config/gcloud/certificate_config.json` (or the path set
  through `GOOGLE_API_CERTIFICATE_CONFIG` or gcloud) to choose an unused IAM address. It opens neither the certificate nor
  the key named there.
- It keeps a stream to Pub/Sub open while the gateway is up, and a small SQLite file in Hermes' plugin data folder with the
  ids of handled requests. An answer stays in it only until it is delivered.
- It connects only to the configured Pub/Sub host and, for Firestore replies, `firestore.googleapis.com`. The machine's proxies,
  CA bundles and TLS key logging settings still apply. It sends no telemetry and runs no shell commands of its own.
