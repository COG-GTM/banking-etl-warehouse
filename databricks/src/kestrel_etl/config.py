import os

CATALOG = "migration_demo"
DEFAULT_PREFIX = "kestrel_fs_1796750899_"
LAYERS = ("bronze", "silver", "gold", "recon")


def resolve_prefix(prefix=None):
    return prefix or os.environ.get("KESTREL_SCHEMA_PREFIX") or DEFAULT_PREFIX


def schema(layer, prefix=None, catalog=CATALOG):
    return f"{catalog}.{resolve_prefix(prefix)}{layer}"


def table(layer, name, prefix=None, catalog=CATALOG):
    return f"{schema(layer, prefix, catalog)}.{name}"
