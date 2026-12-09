"""Abstração de armazenamento: Unity Catalog/Delta no Databricks, Parquet no Spark local.

As camadas chamam só ``read / overwrite / merge / append / max_value``; trocar de motor
não exige mudar uma linha de transformação.
"""

from __future__ import annotations

import os
import shutil
from abc import ABC, abstractmethod
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def is_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


class Catalog(ABC):
    def __init__(self, spark: SparkSession):
        self.spark = spark

    @abstractmethod
    def exists(self, name: str) -> bool: ...

    @abstractmethod
    def read(self, name: str) -> DataFrame: ...

    @abstractmethod
    def overwrite(self, name: str, df: DataFrame) -> None: ...

    @abstractmethod
    def append(self, name: str, df: DataFrame) -> None: ...

    @abstractmethod
    def merge(self, name: str, df: DataFrame, keys: list[str]) -> None: ...

    def max_value(self, name: str, column: str):
        if not self.exists(name):
            return None
        return self.read(name).agg(F.max(column)).collect()[0][0]


class UnityCatalog(Catalog):
    """Tabelas Delta gerenciadas em ``<catalog>.<schema>.<tabela>``."""

    def __init__(
        self, spark: SparkSession, catalog: str, schema: str, comments: dict[str, str] | None = None
    ):
        super().__init__(spark)
        self.catalog, self.schema = catalog, schema
        self.comments = comments or {}

    def fqn(self, name: str) -> str:
        return f"`{self.catalog}`.`{self.schema}`.`{name}`"

    def exists(self, name: str) -> bool:
        return self.spark.catalog.tableExists(f"{self.catalog}.{self.schema}.{name}")

    def read(self, name: str) -> DataFrame:
        return self.spark.table(self.fqn(name))

    def _comment(self, name: str) -> None:
        if name in self.comments:
            text = self.comments[name].replace("'", "\\'")
            self.spark.sql(f"COMMENT ON TABLE {self.fqn(name)} IS '{text}'")

    def overwrite(self, name: str, df: DataFrame) -> None:
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(self.fqn(name))
        self._comment(name)

    def append(self, name: str, df: DataFrame) -> None:
        df.write.mode("append").option("mergeSchema", "true").saveAsTable(self.fqn(name))
        self._comment(name)

    def merge(self, name: str, df: DataFrame, keys: list[str]) -> None:
        if not self.exists(name):
            self.overwrite(name, df)
            return
        from delta.tables import DeltaTable  # disponível no runtime Databricks

        condition = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
        (
            DeltaTable.forName(self.spark, self.fqn(name))
            .alias("t")
            .merge(df.alias("s"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )


class LocalCatalog(Catalog):
    """Parquet em disco, com MERGE emulado (união + deduplicação por chave)."""

    def __init__(self, spark: SparkSession, base_path: str | Path):
        super().__init__(spark)
        self.base = Path(base_path)
        self.base.mkdir(parents=True, exist_ok=True)

    def path(self, name: str) -> Path:
        return self.base / name

    def exists(self, name: str) -> bool:
        return self.path(name).exists()

    def read(self, name: str) -> DataFrame:
        return self.spark.read.parquet(str(self.path(name)))

    def overwrite(self, name: str, df: DataFrame) -> None:
        tmp = self.base / f"{name}__tmp"
        df.write.mode("overwrite").parquet(str(tmp))
        shutil.rmtree(self.path(name), ignore_errors=True)
        tmp.rename(self.path(name))

    def append(self, name: str, df: DataFrame) -> None:
        df.write.mode("append").option("mergeSchema", "true").parquet(str(self.path(name)))

    def merge(self, name: str, df: DataFrame, keys: list[str]) -> None:
        if not self.exists(name):
            self.overwrite(name, df)
            return
        existing = self.read(name).withColumn("__prio", F.lit(1))
        incoming = df.withColumn("__prio", F.lit(0))
        w = Window.partitionBy(*keys).orderBy("__prio")
        merged = (
            existing.unionByName(incoming, allowMissingColumns=True)
            .withColumn("__rn", F.row_number().over(w))
            .filter("__rn = 1")
            .drop("__rn", "__prio")
        )
        self.overwrite(name, merged)
