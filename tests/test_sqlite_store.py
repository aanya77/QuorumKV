from sqlite_store import SQLiteKVStore


def test_sqlite_persists_versions_and_tombstones(tmp_path):
    db_file = tmp_path / "node1.db"

    s1 = SQLiteKVStore(db_file)
    e1 = s1.put("session", "abc")
    e2 = s1.put("session", "xyz")
    assert e2.version > e1.version
    assert s1.get("session") == "xyz"

    tomb = s1.delete("session")
    assert tomb.deleted is True
    assert s1.get("session") is None
    s1.close()

    s2 = SQLiteKVStore(db_file)
    reloaded = s2.get_entry("session")
    assert reloaded is not None
    assert reloaded.deleted is True
    assert reloaded.version == tomb.version
    assert s2.get("session") is None
    s2.close()
