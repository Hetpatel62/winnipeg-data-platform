"""Pure-Python helpers (unit-testable without Spark)."""
import hashlib
import re


def hash_pii(value, salt: str):
    if value is None or str(value).strip() == "":
        return None
    return hashlib.sha256(f"{salt}{str(value).strip().lower()}".encode()).hexdigest()


_POSTAL = re.compile(r"^[ABCEGHJ-NPRSTVXY]\d[A-Z]\s?\d[A-Z]\d$")


def normalize_postal_code(value):
    if value is None:
        return None
    v = str(value).upper().strip()
    if not _POSTAL.match(v):
        return None
    v = v.replace(" ", "")
    return v[:3] + " " + v[3:]


def in_range(value, lo, hi) -> bool:
    return value is not None and lo <= value <= hi


def row_hash(*cols) -> str:
    return hashlib.md5("|".join("" if c is None else str(c) for c in cols).encode()).hexdigest()
