"""Utilidades de Delta Lake (delta-rs vía Polars): escritura idempotente con MERGE."""

import polars as pl
from deltalake import DeltaTable


def exists(path: str) -> bool:
    return DeltaTable.is_deltatable(path)


def read(path: str) -> pl.DataFrame:
    return pl.read_delta(path)


def overwrite(df: pl.DataFrame, path: str) -> None:
    df.write_delta(path, mode="overwrite", delta_write_options={"schema_mode": "overwrite"})


def merge(df: pl.DataFrame, path: str, keys: list[str], update: bool = True) -> None:
    """MERGE por clave de negocio: reejecutar con los mismos datos no duplica nada.

    update=False -> solo inserta lo que no existe (append idempotente, típico de bronze).
    """
    if df.is_empty():
        return
    df = df.unique(subset=keys, keep="last", maintain_order=True)
    if not exists(path):
        df.write_delta(path, mode="overwrite")
        return
    predicate = " AND ".join(f"s.{k} = t.{k}" for k in keys)
    merger = df.write_delta(
        path,
        mode="merge",
        delta_merge_options={"predicate": predicate, "source_alias": "s", "target_alias": "t"},
    )
    if update:
        merger = merger.when_matched_update_all()
    merger.when_not_matched_insert_all().execute()
