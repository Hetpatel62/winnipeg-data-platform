from src.common.transforms import hash_pii, in_range, normalize_postal_code, row_hash


def test_hash_is_deterministic_and_salted():
    assert hash_pii("A@x.com", "s") == hash_pii(" a@X.com ", "s")
    assert hash_pii("a@x.com", "s") != hash_pii("a@x.com", "t")


def test_hash_null_and_blank():
    assert hash_pii(None, "s") is None and hash_pii("  ", "s") is None


def test_postal_code():
    assert normalize_postal_code("r3b2e9") == "R3B 2E9"
    assert normalize_postal_code("12345") is None
    assert normalize_postal_code(None) is None


def test_in_range():
    assert in_range(5, 0, 10) and not in_range(-1, 0, 10) and not in_range(None, 0, 10)


def test_row_hash_changes_on_change():
    assert row_hash("a", 1) != row_hash("a", 2)
    assert row_hash("a", None) == row_hash("a", None)
