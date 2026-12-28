"""Run the plugin's Google calls once, watching file opens from before the first import."""

import os
import sys
import time
from pathlib import Path

topic, subscription, collection, config, error = sys.argv[1:]
plugin = Path(__file__).resolve().parents[1] / "pubsub"
sys.path.insert(0, str(plugin))
opened = set()


def record(event, args):
    if event == "open" and not isinstance(args[0], int):
        opened.add(os.fsdecode(args[0]))


sys.addaudithook(record)
from cloud import Cloud, CloudError, read_key

cloud = Cloud(read_key(sys.stdin.read()), "pubsub.googleapis.com")
try:
    cloud.granted(topic, "pubsub.topics.publish")
    cloud.describe(subscription)
    cloud.publish(topic, {"text": "hi"}, {})
    first = cloud.types.StreamingPullRequest(subscription=subscription, stream_ack_deadline_seconds=30)
    stream = cloud.pull(iter([first]), subscription)
    ids = [message.ack_id for message in next(stream).received_messages]
    cloud.lease(subscription, ids, 30)
    cloud.acknowledge(subscription, ids)
    stream.cancel()
    try:
        assert cloud.create_document(collection, "r-1", {"text": "hi"}, 0)
        assert not error
    except CloudError as exc:
        assert exc.code == error
    time.sleep(0.25)  # Some google-auth versions look up an IAM address in a thread after the first write.
finally:
    cloud.close()

# A test runner can put dependencies from another environment on sys.path.
installed = [plugin, Path(os.__file__).resolve().parent]
installed.extend(Path(p).resolve() for p in sys.path if Path(p).name in ("site-packages", "dist-packages"))
allowed = {Path(config).resolve(), Path(os.environ["REQUESTS_CA_BUNDLE"]).resolve()}
# Importers also try opening sys.path entries themselves, including editable installs' hooks.
files = {Path(name).resolve() for name in opened if name not in sys.path}
assert any(path.is_relative_to(plugin) for path in files)  # the hook saw the import
outside = {path for path in files if not any(path.is_relative_to(root) for root in installed)}
assert outside <= allowed, outside - allowed
