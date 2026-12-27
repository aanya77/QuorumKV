from store import KVStore


def test_replay_persists_puts_overwrites_and_deletes(tmp_path):
    wal = tmp_path / "node1.wal"

    s1 = KVStore(wal)
    s1.put("a", "1")
    s1.put("b", "2")
    s1.put("a", "3")
    s1.delete("b")

    s2 = KVStore(wal)
    assert s2.get("a") == "3"
    assert s2.get("b") is None


def test_torn_tail_line_does_not_crash_replay(tmp_path):
    wal = tmp_path / "node1.wal"

    s1 = KVStore(wal)
    s1.put("k", "v1")

    with wal.open("a", encoding="utf-8") as f:
        f.write('{"op":"put","key":"broken","val')

    s2 = KVStore(wal)
    assert s2.get("k") == "v1"
    assert s2.get("broken") is None
