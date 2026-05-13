from __future__ import annotations

from typing import Any

import orjson


def json_dumps(value: Any) -> bytes:
    return orjson.dumps(value)


def json_loads(value: bytes) -> Any:
    return orjson.loads(value)


def utf8(value: str) -> bytes:
    return value.encode("utf-8")
