"""One small Delta storage adapter: local folders or Unity Catalog tables."""
import re
from pathlib import Path
from pyspark.sql import functions as F

class Warehouse:
    def __init__(self, spark, root=None, catalog=None, schema=None):
        self.spark, self.catalog, self.schema = spark, catalog, schema
        self.root = Path(root).resolve() if root is not None else None
        if self.root is not None:
            self.root.mkdir(parents=True, exist_ok=True)
        else:
            for identifier in (catalog, schema):
                if not identifier or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", identifier):
                    raise ValueError("Use simple catalog and schema identifiers")
            if not schema.startswith("supply_chain_"):
                raise ValueError("Use a dedicated supply_chain_ demo schema")
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")

    def path(self, name):
        layer, table = name.split("_", 1)
        return str(self.root / layer / table)

    def identifier(self, name):
        if self.root is not None:
            return "delta.`" + self.path(name).replace("`", "``") + "`"
        return f"`{self.catalog}`.`{self.schema}`.`{name}`"

    def exists(self, name):
        if self.root is not None:
            return (Path(self.path(name)) / "_delta_log").is_dir()
        return self.spark.catalog.tableExists(f"{self.catalog}.{self.schema}.{name}")

    def read(self, name):
        if self.root is not None:
            return self.spark.read.format("delta").load(self.path(name))
        return self.spark.table(self.identifier(name))

    def write(self, name, frame, mode="append"):
        writer = frame.write.format("delta").mode(mode)
        if self.root is not None:
            writer.save(self.path(name))
        else:
            writer.saveAsTable(self.identifier(name))

    def merge(self, name, frame, keys, versioned=False):
        """Return planned inserts and updates; the caller enforces unique source keys."""
        if not self.exists(name):
            n = frame.count()
            self.write(name, frame, "error")
            return n, 0
        target = self.read(name)
        key_condition = " AND ".join(f"d.{k} = s.{k}" for k in keys)
        src = frame.alias("s")
        joined = src.join(target.alias("d"), [F.col(f"s.{k}") == F.col(f"d.{k}") for k in keys], "left")
        absent = F.col(f"d.{keys[0]}").isNull()
        newer = (F.col("s.source_version") > F.col("d.source_version")) if versioned else F.lit(False)
        counts = joined.agg(F.count(F.when(absent, 1)).alias("inserts"),
                            F.count(F.when(~absent & newer, 1)).alias("updates")).first()
        inserts, updates = counts["inserts"], counts["updates"]
        if inserts or updates:
            frame.createOrReplaceTempView("_lakehouse_merge_source")
            matched = "WHEN MATCHED AND s.source_version > d.source_version THEN UPDATE SET *" if versioned else ""
            self.spark.sql(f"""MERGE INTO {self.identifier(name)} d
                USING _lakehouse_merge_source s ON {key_condition}
                {matched}
                WHEN NOT MATCHED THEN INSERT *""")
        return inserts, updates

def make_spark():
    """Local Spark only; Databricks notebooks use the existing spark session."""
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    import os
    builder = (SparkSession.builder.appName("SupplyChainLakehouse")
               .master(os.environ.get("SPARK_MASTER", "local[2]"))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.databricks.delta.snapshotPartitions", "4")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.ansi.enabled", "true")
               .config("spark.driver.memory", "2g"))
    if os.environ.get("DELTA_JARS"):
        builder = builder.config("spark.jars", os.environ["DELTA_JARS"])
        session = builder.getOrCreate()
    else:
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    return session
