from pyspark.sql import SparkSession, DataFrame
import pathlib
def read_parquet(filedir: str) -> DataFrame:
    paths = [str(path) for path in pathlib.Path(filedir).rglob("*.parquet")]
    df1 = (spark
           .read
           .option("mergeSchema", "true")
           .parquet(*paths))
    return df1

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def diff_engine(old_df: DataFrame, new_df: DataFrame) -> DataFrame:
    """
    Compare two DataFrames with the same Wikipedia metadata schema and return
    a chronologically ordered diff of ADDED, DELETED, and CHANGED articles.

    Detection logic:
    - ADDED:   page_id exists in new_df but not in old_df
    - DELETED: page_id exists in old_df but not in new_df
    - CHANGED: page_id exists in both, but page_signature differs
                (or any other tracked field — title, contributor, etc.)
    """
    window = Window.partitionBy("page_id").orderBy(F.col("revision_date").desc(), F.col("revision_id").desc())

    old_latest = (
        old_df
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    new_latest = (
        new_df
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )
    added = (
        new_latest
        .join(old_latest.select("page_id"), on="page_id", how="left_anti")
        .withColumn("event_type", F.lit("ADDED"))
        .withColumn("event_date", F.col("revision_date"))
    )
    deleted = (
        old_latest
        .join(new_latest.select("page_id"), on="page_id", how="left_anti")
        .withColumn("event_type", F.lit("DELETED"))
        .withColumn("event_date", F.col("revision_date"))
    )
    changed = (
        new_latest.alias("new")
        .join(old_latest.alias("old"), on="page_id", how="inner")
        .filter(
            F.col("new.page_signature") != F.col("old.page_signature")
        )
        .select(
            F.col("new.page_id"),
            F.col("new.revision_id"),
            F.col("new.title"),
            F.col("new.contributor_id"),
            F.col("new.revision_date"),
            F.col("new.parent_revision_id"),
            F.col("new.contributor_username"),
            F.col("new.comment"),
            F.col("new.origin"),
            F.col("new.page_signature"),
        )
        .withColumn("event_type", F.lit("CHANGED"))
        .withColumn("event_date", F.col("revision_date"))
    )

    diff_df = (
        added
        .union(deleted)
        .union(changed)
        .orderBy(F.col("event_date").asc(), F.col("page_id").asc())
    )

    return diff_df

spark = (SparkSession.builder
         .master("local[3]")
         .appName("diff_engine")
         .config("spark.driver.memory", "4g")
         .config("spark.pyarrow.enabled", "true")
         .config("spark.sql.execution.arrow.pyspark.enabled", "true")
         .config("spark.sql.shuffle.partitions", "128")
         .config("spark.log.level", "ERROR")
         .getOrCreate())

old_df_meta = read_parquet("data/old_processed/metadata")
new_df_mata = read_parquet("data/processed/metadata")
diff_df = diff_engine(old_df_meta, new_df_mata)
diff_df.write.csv("data/diff")
spark.stop()