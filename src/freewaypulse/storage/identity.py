"""Exact portal-json-v1 serialization and portable UTC identifiers."""
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import math
import re


class StorageError(ValueError):
    pass


class Conflict(StorageError):
    pass


def require(ok, message):
    if not ok:
        raise StorageError(message)


def loads(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            require(key not in result, "Duplicate JSON key")
            result[key] = value
        return result

    def invalid(value):
        raise StorageError("Nonfinite JSON number: " + value)
    return json.loads(raw, parse_int=Decimal, parse_float=Decimal,
                      object_pairs_hook=pairs, parse_constant=invalid)


def canonical(value):
    def encode(v):
        if isinstance(v, datetime):
            return encode(utc_text(v, seconds=False))
        if v is None:
            return "null"
        if isinstance(v, bool):
            return "true" if v else "false"
        if isinstance(v, (int, float, Decimal)):
            number = Decimal(str(v))
            require(number.is_finite(), "Nonfinite number")
            if not number:
                return "0"
            text = format(number, "f")
            return text.rstrip("0").rstrip(".") if "." in text else text
        if isinstance(v, str):
            return json.dumps(v, ensure_ascii=False, separators=(",", ":"))
        if isinstance(v, dict):
            require(all(isinstance(k, str) for k in v), "JSON keys must be strings")
            return "{" + ",".join(encode(k) + ":" + encode(v[k]) for k in sorted(v)) + "}"
        if isinstance(v, (list, tuple)):
            return "[" + ",".join(encode(x) for x in v) + "]"
        raise StorageError("Unsupported JSON type: " + type(v).__name__)
    return encode(value).encode("utf-8")


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def component(value, name="identifier", path=False):
    require(isinstance(value, str) and value and "|" not in value, "Invalid " + name)
    if path:
        require(bool(re.fullmatch(r"[A-Za-z0-9_-]{1,96}", value)), "Unsafe " + name)
    return value


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(isinstance(value, datetime) and value.tzinfo is not None, "Offset-aware timestamp required")
    return value.astimezone(timezone.utc)


def utc_text(value, seconds=True):
    value = utc(value)
    if seconds:
        require(value.microsecond == 0, "Identifier timestamp must use whole seconds")
    return value.isoformat(timespec="seconds" if seconds else "microseconds").replace("+00:00", "Z")


def integer(value, name, minimum=0):
    require(not isinstance(value, bool) and isinstance(value, (int, Decimal))
            and value == int(value) and value >= minimum, "Invalid " + name)
    return int(value)


def number(value, name, minimum=None, maximum=None, nullable=False):
    if value is None and nullable:
        return None
    require(not isinstance(value, bool) and isinstance(value, (int, float, Decimal)), "Invalid " + name)
    value = float(value)
    require(math.isfinite(value) and (minimum is None or value >= minimum)
            and (maximum is None or value <= maximum), "Out-of-range " + name)
    return value
