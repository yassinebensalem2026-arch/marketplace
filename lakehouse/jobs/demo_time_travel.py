"""Démonstration Delta Lake : historique, lecture d'une version passée (time travel), incident puis RESTORE.

  python -m jobs.demo_time_travel              # historique + comparaison version initiale / courante
  python -m jobs.demo_time_travel --incident   # un « job défectueux » écrase daily_sales, on constate, puis on restaure la version saine
"""
import sys

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from .common import build_spark, zone_path


def show_history(spark, path, label):
    print(f"\n=== Historique de {label} ===")
    DeltaTable.forPath(spark, path).history().select("version", "timestamp", "operation", F.col("operationMetrics").getItem("numOutputRows").alias("rows_written")).show(10, truncate=False)


def main() -> None:
    spark = build_spark("demo-time-travel")
    spark.sparkContext.setLogLevel("ERROR")
    path = zone_path("consumption", "daily_sales")
    show_history(spark, path, "consumption.daily_sales")
    versions = [r.version for r in DeltaTable.forPath(spark, path).history().select("version").collect()]
    first, last = min(versions), max(versions)
    print(f"Lignes en version {first} : {spark.read.format('delta').option('versionAsOf', first).load(path).count()}")
    print(f"Lignes en version {last} (courante) : {spark.read.format('delta').load(path).count()}")
    if "--incident" in sys.argv:
        healthy = last
        print("\n>>> INCIDENT : un job défectueux écrase daily_sales avec une seule ligne fausse")
        bad = spark.createDataFrame([("1970-01-01", 0, 0, 0, 0, 0)], "day string, orders long, paid_orders long, failed_orders long, revenue_cents long, avg_basket_cents long")
        bad.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)
        print(f"Après incident : {spark.read.format('delta').load(path).count()} ligne(s)")
        DeltaTable.forPath(spark, path).restoreToVersion(healthy)
        print(f"\n>>> RESTORE à la version {healthy}")
        print(f"Après restauration : {spark.read.format('delta').load(path).count()} lignes")
        show_history(spark, path, "consumption.daily_sales (après RESTORE)")


if __name__ == "__main__":
    main()
