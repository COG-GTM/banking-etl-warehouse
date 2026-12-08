import os

DEFAULT_CATALOG = "migration_demo"
DEFAULT_PREFIX = "kestrel_fs_1796750899_"
LAYERS = ("bronze", "silver", "gold", "recon")
CATALOG = DEFAULT_CATALOG


def resolve_prefix(prefix=None):
    return prefix or os.environ.get("KESTREL_SCHEMA_PREFIX") or DEFAULT_PREFIX


def resolve_catalog(catalog=None):
    return catalog or os.environ.get("KESTREL_CATALOG") or DEFAULT_CATALOG


def schema(layer, prefix=None, catalog=None):
    return f"{resolve_catalog(catalog)}.{resolve_prefix(prefix)}{layer}"


def table(layer, name, prefix=None, catalog=None):
    return f"{schema(layer, prefix, catalog)}.{name}"
