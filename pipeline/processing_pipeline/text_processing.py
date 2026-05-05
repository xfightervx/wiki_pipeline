from pyspark.sql.session import  SparkSession
from pyspark.sql.types import *
import pyspark.sql.functions as F
import pyspark
import pyarrow.parquet as pq
import pyarrow as pa
import pathlib
from extraction_pipeline.utils import RAW_SCHEMA

def fit_schema(df : pyspark.sql.DataFrame) -> pyspark.sql.DataFrame :
    df = (df
          .drop("None_ns")
          .drop("page_model")
          .drop("page_format")
          .drop("page_sha1")
          .drop("revision_ip")
    )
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
    df = (df
          .drop("None_id")
          .drop("page_timestamp")
          .drop("revision_datetime")
          .drop("None_title")
          .drop("page_parentid")
          .drop("revision_username")
          .drop("page_comment")
          .drop("page_origin")
          .drop("page_text"))
    # df["page_id"] = df["page_id"].replace("", np.nan).fillna("0")
    # df["page_parentid"] = df["page_parentid"].replace("", np.nan).fillna("0")
    # df["title"] = df["None_title"]
    # df["contributor_id"] = df["revision_id"].astype("int")
    # df["revision_id"] = df["page_id"].astype(int)
    # df["page_id"] = df["None_id"].astype(int)
    # df["revision_datetime"] = pd.to_datetime(df["page_timestamp"])
    # df["revision_date"] = df["revision_datetime"].dt.date
    # df["revision_time"] = df["revision_datetime"].dt.time
    # df["parent_revision_id"] = df["page_parentid"].astype("int")
    # df["contributor_username"] = df["revision_username"]
    # df["comment"] = df["page_comment"]
    # df["origin"] = df["page_origin"].astype(int)
    # df["text"] = df["page_text"]
    # df = df.drop(["None_id","page_timestamp","revision_datetime","None_title","page_parentid","revision_username","page_comment","page_origin","page_text"],axis=1)
    return df
def arrow_to_spark_schema(arrow_schema: pa.Schema) -> StructType:
    type_map = {
        pa.int8():        ByteType(),
        pa.int16():       ShortType(),
        pa.int32():       IntegerType(),
        pa.int64():       LongType(),
        pa.uint8():       ShortType(),
        pa.uint16():      IntegerType(),
        pa.uint32():      LongType(),
        pa.uint64():      LongType(),
        pa.float16():     FloatType(),
        pa.float32():     FloatType(),
        pa.float64():     DoubleType(),
        pa.string():      StringType(),
        pa.large_string():StringType(),
        pa.utf8():        StringType(),
        pa.bool_():       BooleanType(),
        pa.date32():      DateType(),
        pa.binary():      BinaryType(),
        pa.large_binary():BinaryType(),
    }

    def convert_type(arrow_type):
        if pa.types.is_timestamp(arrow_type):
            return TimestampType()
        if pa.types.is_list(arrow_type):
            return ArrayType(convert_type(arrow_type.value_type))
        if pa.types.is_struct(arrow_type):
            return StructType([
                StructField(f.name, convert_type(f.type), nullable=True)
                for f in arrow_type
            ])
        if pa.types.is_map(arrow_type):
            return MapType(convert_type(arrow_type.key_type), convert_type(arrow_type.item_type))
        if pa.types.is_decimal(arrow_type):
            return DecimalType(arrow_type.precision, arrow_type.scale)
        return type_map.get(arrow_type, StringType())  # fallback to StringType

    fields = [
        StructField(field.name, convert_type(field.type), nullable=field.nullable)
        for field in arrow_schema
    ]
    return StructType(fields)

def read_parquet(filedir: str) -> pyspark.sql.DataFrame:
    paths = [str(path) for path in pathlib.Path(filedir).rglob("*.parquet")]
    spark_schema = arrow_to_spark_schema(RAW_SCHEMA)
    df1 = (spark
           .read
           .schema(spark_schema)
           .option("mergeSchema", "true")
           .parquet(*paths))
    return df1



spark = (SparkSession.builder
         .master("local[*]")
         .appName("text_processing")
         .config("spark.driver.memory", "4g")
         .config("spark.python.profile", "true")
         .config("spark.pyarrow.enabled", "true")
         .config("spark.sql.execution.arrow.pyspark.enabled", "true")
         .config("spark.log.level", "ERROR")
         .getOrCreate())

df = read_parquet("../data/")
df = fit_schema(df)