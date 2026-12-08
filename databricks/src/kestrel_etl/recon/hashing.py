"""Spark implementation of the CONTRACT.md canonical row hash (Spark Connect safe)."""
from pyspark.sql import functions as F

from .canonical import NULL, SEP, keyed_rows, sha256_hex
from .spec import DATE, DECIMAL, INT, STRING, TIMESTAMP, norm

_CANON = {
    INT: "CAST(CAST({c} AS BIGINT) AS STRING)",
    DECIMAL: "CAST(CAST({c} AS DECIMAL(38,4)) AS STRING)",
    DATE: "date_format(CAST({c} AS DATE), 'yyyy-MM-dd')",
    TIMESTAMP: "date_format(CAST({c} AS TIMESTAMP), 'yyyy-MM-dd HH:mm:ss.SSS')",
    # chr() keeps the backslash escaping independent of spark.sql.parser.escapedStringLiterals.
    STRING: "replace(replace(replace(replace(CAST({c} AS STRING), chr(92), repeat(chr(92), 2)), '|', "
            "concat(chr(92), '|')), chr(10), concat(chr(92), 'n')), chr(13), concat(chr(92), 'r'))",
}


def canonical_column(column, ctype):
    """Canonical text Column for `column` (a resolved column name) of contract type `ctype`."""
    return F.coalesce(F.expr(_CANON[ctype].format(c=f"`{column}`")), F.lit(NULL))


def _checksum(col):
    return F.sha2(F.array_join(F.array_sort(F.collect_list(col)), "\n"), 256)


def table_metrics(df, spec, row_limit=500):
    """row_count, checksum, per-column hashes and (small tables) per-key row hashes for a gold DataFrame."""
    by_norm = {norm(f.name): f for f in df.schema.fields}
    resolved = {name: by_norm.get(norm(name)) for name in spec.column_names}
    canon = [
        canonical_column(f.name, t) if f is not None else F.lit(NULL)
        for f, t in ((resolved[n], t) for n, t in spec.columns)
    ]
    names = [f"c{i}" for i in range(len(canon))]
    key = [names[spec.column_names.index(k)] for k in spec.key]
    base = (
        df.select(*[c.alias(n) for c, n in zip(canon, names)])
        .withColumn("_row", F.concat_ws(SEP, *names))
        .withColumn("_key", F.concat_ws(SEP, *key) if key else F.col("_row"))
    )
    agg = base.agg(
        F.count(F.lit(1)).alias("row_count"),
        _checksum(F.sha2("_row", 256)).alias("checksum"),
        *[_checksum(F.sha2(n, 256)).alias(f"h_{n}") for n in names],
    ).collect()[0]
    result = {
        "row_count": int(agg["row_count"]),
        "checksum": agg["checksum"],
        "columns": {name: agg[f"h_{n}"] if resolved[name] is not None else None
                    for name, n in zip(spec.column_names, names)},
        "target_columns": {
            name: ({"name": f.name, "type": f.dataType.simpleString()} if f is not None else None)
            for name, f in resolved.items()
        },
    }
    if result["row_count"] <= row_limit:
        # Ship hashes, not row text, so job output and logs never carry warehouse values. Keyless objects are keyed
        # by the row itself, so their keys are hashed too (compare.row_diffs does the same on the oracle side).
        keyed = keyed_rows((r["_key"], r["_row"]) for r in base.select("_key", "_row").collect())
        result["row_hashes"] = {(k if spec.key else sha256_hex(k)): sha256_hex(v) for k, v in keyed.items()}
    return result
