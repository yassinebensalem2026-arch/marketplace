"""Accès au stockage du lac. `DeltaStore` (production : Delta Lake sur MinIO) et `ParquetStore` (tests locaux sans jars Delta)
exposent la même interface : le pipeline ne sait pas lequel il utilise."""
import shutil
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


class DeltaStore:
    """Delta Lake : transactions ACID, MERGE, historique des versions (time travel), pas d'écriture à moitié."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def exists(self, path: str) -> bool:
        from delta.tables import DeltaTable
        return DeltaTable.isDeltaTable(self.spark, path)

    def read(self, path: str) -> DataFrame:
        return self.spark.read.format("delta").load(path)

    def append(self, df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
        w = df.write.format("delta").mode("append")
        (w.partitionBy(*partition_by) if partition_by else w).save(path)

    def overwrite(self, df: DataFrame, path: str) -> None:
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)

    def upsert(self, df: DataFrame, path: str, keys: list[str]) -> None:
        from delta.tables import DeltaTable
        df = df.dropDuplicates(keys)
        if not self.exists(path):
            df.write.format("delta").save(path)
            return
        cond = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
        DeltaTable.forPath(self.spark, path).alias("t").merge(df.alias("s"), cond).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    def version(self, path: str) -> int | None:
        from delta.tables import DeltaTable
        return int(DeltaTable.forPath(self.spark, path).history(1).select("version").first()[0]) if self.exists(path) else None


class ParquetStore:
    """Équivalent minimal sur disque local, uniquement pour les tests unitaires du pipeline (pas de transactions)."""

    def __init__(self, spark: SparkSession):
        self.spark, self._versions = spark, {}

    def _bump(self, path):
        self._versions[path] = self._versions.get(path, -1) + 1
        self.spark.catalog.clearCache()      # les fichiers ont changé sous le même chemin : un DataFrame .cache() d'avant serait périmé (Delta, lui, est versionné)

    def exists(self, path: str) -> bool:
        return Path(path).exists()

    def read(self, path: str) -> DataFrame:
        return self.spark.read.parquet(path)

    def append(self, df, path, partition_by=None):
        df.write.mode("append").parquet(path)
        self._bump(path)

    def overwrite(self, df, path):
        tmp = path + "__tmp"
        df.write.mode("overwrite").parquet(tmp)
        shutil.rmtree(path, ignore_errors=True)
        shutil.move(tmp, path)
        self._bump(path)

    def upsert(self, df, path, keys):
        df = df.dropDuplicates(keys)
        if not self.exists(path):
            return self.overwrite(df, path)
        kept = self.read(path).join(df, keys, "left_anti")
        self.overwrite(kept.unionByName(df, allowMissingColumns=True), path)

    def version(self, path):
        return self._versions.get(path)
