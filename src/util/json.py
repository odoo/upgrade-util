from __future__ import absolute_import

from decimal import Decimal

__all__ = ["dumps", "load", "loads"]

try:
    import orjson
except ImportError:
    import json

    def _default(value):
        if isinstance(value, Decimal):
            return float(value)
        raise TypeError

    def dumps(value, sort_keys=False):
        return json.dumps(value, sort_keys=sort_keys, separators=(",", ":"), default=_default)

    def loads(value):
        return json.loads(value)

    def load(fp):
        return json.load(fp)
else:

    def _default(value):
        # orjson doesn't serialize tuple subclasses (e.g. namedtuples)
        if isinstance(value, tuple):
            return list(value)
        if isinstance(value, Decimal):
            return float(value)
        raise TypeError

    def dumps(value, sort_keys=False):
        option = orjson.OPT_NON_STR_KEYS
        if sort_keys:
            option |= orjson.OPT_SORT_KEYS
        return orjson.dumps(value, default=_default, option=option).decode()

    def loads(value):
        return orjson.loads(value)

    def load(fp):
        return orjson.loads(fp.read())
