from pyspark.sql.session import  SparkSession
from pyspark.sql.types import StructField, StringType, StructType, ArrayType,IntegerType, MapType
import pyspark.sql.functions as F
from pyspark.sql import DataFrame
import tiktoken
import pandas as pd
import pathlib
import re
import time
from extraction_pipeline.utils import RAW_SCHEMA
from processing_pipeline.utils import ref_processing, parse_sections, detemplating, arrow_to_spark_schema

IGNORE_HEADERS = { "references", "notes", "footnotes", "bibliography",
                   "sources", "further reading", "external links", "see also",
                     "discography", "filmography", "awards", "awards and nominations",
                       "career statistics", "statistics", "episode list",
                         "track listing", "personnel", "cast", "gallery",
                }

DETEMPLATING_REGEX = r"\{\{.*?\}\}|<ref.*?>.*?</ref>|<.*?>"

def fit_schema(df : DataFrame) -> DataFrame :
    df = df.drop(*["None_ns","page_model","page_format","page_sha1","revision_ip"])
    df = (df
          .withColumn("revision_id", F.when((F.col("revision_id").isNull()) | (F.col("revision_id") == ""), "0").otherwise(F.col("revision_id")))
          .withColumn("page_id", F.when((F.col("page_id").isNull()) | (F.col("page_id") == ""), "0").otherwise(F.col("page_id")))
          .withColumn("page_parentid", F.when((F.col("page_parentid").isNull()) | (F.col("page_parentid") == ""), "0").otherwise(F.col("page_parentid")))
          .withColumn("title", F.col("None_title"))
          .withColumn("contributor_id", F.col("revision_id"))
          .withColumn("revision_id", F.col("page_id").cast("int"))
          .withColumn("page_id", F.col("None_id"))
          .withColumn("revision_datetime", F.to_timestamp(F.col("page_timestamp")))
          .withColumn("revision_date", F.to_date(F.col("revision_datetime")))
          .withColumn("parent_revision_id", F.col("page_parentid").cast("int"))
          .withColumn("contributor_username", F.col("revision_username"))
          .withColumn("comment", F.col("page_comment"))
          .withColumn("origin", F.col("page_origin").cast("int"))
          .withColumn("text", F.col("page_text")))
    df = df.drop(*["None_id","page_timestamp","revision_datetime","None_title","page_parentid","revision_username",
                   "page_comment","page_origin","page_text"])
    return df

def read_parquet(filedir: str) -> DataFrame:
    paths = [str(path) for path in pathlib.Path(filedir).rglob("*.parquet")]
    spark_schema = arrow_to_spark_schema(RAW_SCHEMA)
    df1 = (spark
           .read
           .schema(spark_schema)
           .option("mergeSchema", "true")
           .parquet(*paths))
    return df1

_ENCODER = None

def _get_encoder():
    global _ENCODER
    if _ENCODER is None:
        _ENCODER = tiktoken.encoding_for_model("gpt-3.5-turbo")
    return _ENCODER

start_time = time.time()
spark = (SparkSession.builder
         .master("local[3]")
         .appName("text_processing")
         .config("spark.driver.memory", "4g")
        #  .config("spark.python.profile", "true")
         .config("spark.pyarrow.enabled", "true")
         .config("spark.sql.execution.arrow.pyspark.enabled", "true")
         .config("spark.sql.shuffle.partitions", "128")
         .config("spark.log.level", "ERROR")
         .getOrCreate())

paragraph_schema = StructType([
    StructField("text", StringType(), nullable=True),
    StructField("title", StringType(), nullable=True),
    StructField("rank", IntegerType(), nullable=True),
])
@F.pandas_udf(ArrayType(paragraph_schema))
def process_text(texts: pd.Series) -> pd.Series:
    """
    Vectorised: receives a whole batch as a Series, returns a Series of lists.
    Each element is a list of (text, title, rank) tuples.
    Arrow batch transfer replaces Python row-by-row pickling.
    """
    def _process_one(text):
        if text is None:
            return []
        paragraphs = parse_sections(text)
        return [(ref_processing(p[0]), p[1], p[2]) for p in paragraphs]

    return texts.apply(_process_one)


CHUNK_SIZE = 512
OVERLAP = 16
STRIDE = CHUNK_SIZE - OVERLAP
# tried using chonkie but it takes soo much ressources and crashes the systen not recommended
@F.pandas_udf(ArrayType(StringType()))
def chunk_text(texts: pd.Series) -> pd.Series:
    """
    Vectorised chunking with tiktoken.
    The encoder is instantiated once per worker process (module-level cache),
    eliminating both broadcast serialization overhead and repeated construction.
    """
    enc = _get_encoder()

    def _chunk_one(text):
        if text is None:
            return []
        tokens = enc.encode(text)
        chunks = []
        for start in range(0, len(tokens), STRIDE):
            chunk_tokens = tokens[start:start + CHUNK_SIZE]
            if not chunk_tokens:
                break
            chunks.append(enc.decode(chunk_tokens))
            if start + CHUNK_SIZE >= len(tokens):
                break
        return chunks

    return texts.apply(_chunk_one)

df = read_parquet("data/extracted")
df = fit_schema(df)
df = df.filter(~F.col("text").startswith("#REDIRECT"))
df = (df
      .withColumn("page_signature", F.sha2(F.col("text"), 256))
      .withColumn("paragraphes", process_text(F.col("text")))
      .withColumn("paragraphe_count", F.size(F.col("paragraphes")))
)
df = df.select("*", F.posexplode(F.col("paragraphes")).alias("par_pos", "paragraphe"))
df = (df
      .filter(~F.col("paragraphe.title").isin(IGNORE_HEADERS))
      .withColumn("paragraphe_clean",
          F.regexp_replace(
              F.regexp_replace(F.lower(F.col("paragraphe.text")), r"[^a-zA-Z0-9\s]", ""),
              DETEMPLATING_REGEX, ""
          )
      )
)
df = df.cache()
df.count()
df_chunk = (df
    .select("page_id", "par_pos", chunk_text(F.col("paragraphe_clean")).alias("chunks"))
    .select("*", F.posexplode("chunks").alias("pos_order", "chunk"))
    .drop("chunks")
)
df = df.drop("text", "paragraphes", "paragraphe_count", "par_pos", "paragraphe", "paragraphe_clean")
df = df.drop_duplicates()
df.write.parquet("data/processed/metadata","overwrite")
df_chunk.write.parquet("data/processed/chunks","overwrite")
spark.stop()
print(time.time() - start_time)