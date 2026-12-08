"""Pure-Python reference implementation of the CONTRACT.md canonical row hash.

Used by the source side (recon/compare.py) and by tests as the oracle that the
Spark and T-SQL implementations must reproduce byte for byte.
"""
import hashlib
import re
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal

from .spec import DATE, DECIMAL, INT, STRING, TIMESTAMP

NULL = "\\N"
SEP = "|"
_FOUR_DP = Decimal("0.0001")
_TS = re.compile(r"^(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2})(?::(\d{2})(?:\.(\d+))?)?)?")
_ESCAPES = (("\\", "\\\\"), ("|", "\\|"), ("\n", "\\n"), ("\r", "\\r"))


def sha256_hex(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def canon(value, ctype):
    """Canonical text for one value of a contract type (INT, DECIMAL, DATE, TIMESTAMP, STRING)."""
    if value is None:
        return NULL
    if ctype == INT:
        return str(int(Decimal(str(value))))
    if ctype == DECIMAL:
        q = Decimal(str(value)).quantize(_FOUR_DP, rounding=ROUND_HALF_UP)
        return format(q if q != 0 else Decimal("0.0000"), "f")
    if ctype in (DATE, TIMESTAMP):
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%d") if ctype == DATE else value.strftime("%Y-%m-%d %H:%M:%S.%f")[:23]
        if isinstance(value, date):
            return value.isoformat() if ctype == DATE else f"{value.isoformat()} 00:00:00.000"
        m = _TS.match(str(value).strip())
        if not m:
            raise ValueError(f"unparseable {ctype} value: {value!r}")
        if ctype == DATE:
            return m.group(1)
        return f"{m.group(1)} {m.group(2) or '00:00'}:{m.group(3) or '00'}.{(m.group(4) or '').ljust(3, '0')[:3]}"
    if ctype == STRING:
        text = value if isinstance(value, str) else str(value)
        for raw, esc in _ESCAPES:
            text = text.replace(raw, esc)
        return text
    raise ValueError(f"unknown contract type {ctype}")


def row_string(values, ctypes):
    return SEP.join(canon(v, t) for v, t in zip(values, ctypes))


def aggregate(hashes):
    """Table/column checksum: SHA-256 of the per-row hashes sorted ascending, joined with newlines."""
    return sha256_hex("\n".join(sorted(hashes)))


def keyed_rows(pairs):
    """[(key, row_string)] -> {key: row_string}; duplicate keys get a deterministic `#n` suffix."""
    out, seen = {}, {}
    for key, row in sorted(pairs):
        n = seen[key] = seen.get(key, 0) + 1
        out[key if n == 1 else f"{key}#{n}"] = row
    return out


def table_metrics(rows, spec, row_limit=500):
    """Metrics for `rows` (sequences of raw values in spec column order)."""
    ctypes = spec.column_types
    canon_rows = [[canon(v, t) for v, t in zip(r, ctypes)] for r in rows]
    key_idx = [spec.column_names.index(k) for k in spec.key]
    row_strings = [SEP.join(c) for c in canon_rows]
    result = {
        "row_count": len(rows),
        "checksum": aggregate(sha256_hex(s) for s in row_strings),
        "columns": {
            name: aggregate(sha256_hex(c[i]) for c in canon_rows) for i, name in enumerate(spec.column_names)
        },
    }
    if len(rows) <= row_limit:
        result["rows"] = keyed_rows(
            (SEP.join(c[i] for i in key_idx) if key_idx else s, s) for c, s in zip(canon_rows, row_strings)
        )
    return result
