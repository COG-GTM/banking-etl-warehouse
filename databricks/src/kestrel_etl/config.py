import os
import re

_IDENTIFIER = re.compile(r"[A-Za-z0-9_]+")

DEFAULT_CATALOG = "migration_demo"
DEFAULT_PREFIX = "kestrel_fs_1796750899_"
LAYERS = ("bronze", "silver", "gold", "recon")
CATALOG = DEFAULT_CATALOG


def _identifier(value, what):
    """Prefix/catalog end up unquoted in DDL: allow only [A-Za-z0-9_]."""
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"invalid {what} {value!r}: use letters, digits and underscores only")
    return value


def resolve_prefix(prefix=None):
    return _identifier(prefix or os.environ.get("KESTREL_SCHEMA_PREFIX") or DEFAULT_PREFIX, "schema prefix")


def resolve_catalog(catalog=None):
    return _identifier(catalog or os.environ.get("KESTREL_CATALOG") or DEFAULT_CATALOG, "catalog")


def schema(layer, prefix=None, catalog=None):
    return f"{resolve_catalog(catalog)}.{resolve_prefix(prefix)}{layer}"


def table(layer, name, prefix=None, catalog=None):
    return f"{schema(layer, prefix, catalog)}.{name}"
