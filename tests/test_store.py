import stat

from pubsub_parts import store as store_module


def open_store(path):
    store = store_module.RequestStore(path)
    store.open()
    return store


def test_a_claim_survives_a_restart(tmp_path):
    assert open_store(tmp_path).claim("r-1", "c")
    again = open_store(tmp_path)
    assert not again.claim("r-1", "c")
    assert again.running() == [("r-1", "c")]


def test_an_undelivered_reply_waits_and_is_then_forgotten(tmp_path):
    store = open_store(tmp_path)
    store.claim("r-1", "c")
    store.finish("r-1", {"request_id": "r-1", "text": "private answer"})
    again = open_store(tmp_path)
    assert again.unsent() == ["r-1"] and again.reply("r-1") == {"request_id": "r-1", "text": "private answer"}
    store.sent("r-1")
    assert store.unsent() == [] and store.reply("r-1") is None and store.running() == []
    assert b"private answer" not in (tmp_path / "requests.db").read_bytes()
    assert not store.claim("r-1", "c")


def test_the_first_outcome_stands(tmp_path):
    store = open_store(tmp_path)
    store.claim("r-1", "c")
    store.finish("r-1", {"text": "answer"})
    store.finish("r-1", {"text": "interrupted"})
    assert store.reply("r-1") == {"text": "answer"}


def test_only_old_finished_rows_are_pruned(tmp_path, monkeypatch):
    store = open_store(tmp_path)
    store.claim("done", "c")
    store.sent("done")
    store.claim("waiting", "c")
    store.finish("waiting", {"request_id": "waiting"})
    store.attempt("turned-away")
    now = store_module.time.time()
    monkeypatch.setattr(store_module.time, "time", lambda: now + 31.5 * 86_400)  # Google may still replay it
    assert not store.claim("done", "c")
    monkeypatch.setattr(store_module.time, "time", lambda: now + 32 * 86_400 + 5)
    assert store.claim("done", "c")
    assert not store.claim("waiting", "c")
    assert store.attempt("turned-away") == 1


def test_attempts_survive_a_restart_and_end_with_the_claim(tmp_path):
    assert [open_store(tmp_path).attempt("r-1") for _ in range(3)] == [1, 2, 3]
    store = open_store(tmp_path)
    assert store.attempt("r-2") == 1
    store.claim("r-1", "c")
    assert store.attempt("r-1") == 1


def test_the_file_is_private(tmp_path):
    open_store(tmp_path / "data")
    assert stat.S_IMODE((tmp_path / "data" / "requests.db").stat().st_mode) == 0o600
