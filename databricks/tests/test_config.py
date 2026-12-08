from kestrel_etl import config


def test_defaults(monkeypatch):
    monkeypatch.delenv("KESTREL_SCHEMA_PREFIX", raising=False)
    monkeypatch.delenv("KESTREL_CATALOG", raising=False)
    assert config.schema("bronze") == "migration_demo.kestrel_fs_1796750899_bronze"
    assert config.table("gold", "dim_branch") == "migration_demo.kestrel_fs_1796750899_gold.dim_branch"


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("KESTREL_SCHEMA_PREFIX", "kestrel_fs_test_")
    monkeypatch.setenv("KESTREL_CATALOG", "spark_catalog")
    assert config.table("recon", "dq_results") == "spark_catalog.kestrel_fs_test_recon.dq_results"


def test_explicit_args_win(monkeypatch):
    monkeypatch.setenv("KESTREL_SCHEMA_PREFIX", "ignored_")
    assert config.schema("silver", prefix="p_", catalog="c") == "c.p_silver"
    assert config.LAYERS == ("bronze", "silver", "gold", "recon")


def test_rejects_non_identifier_input():
    import pytest

    for bad in ("x; DROP SCHEMA y", "a.b_", "p` ", "kestrel-fs_"):
        with pytest.raises(ValueError):
            config.schema("bronze", prefix=bad)
    with pytest.raises(ValueError):
        config.table("gold", "t", catalog="c LOCATION 's3://x'")
