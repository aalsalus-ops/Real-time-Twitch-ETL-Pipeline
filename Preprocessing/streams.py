from pyspark.sql.functions import col, split, explode, regexp_replace, to_timestamp
from pyspark.sql.types import BooleanType, LongType
from Preprocessing.utils import clean_title_udf, lang_name_udf, trim_string_columns
from pyspark.sql import DataFrame

def preprocess_streams(streams_df: DataFrame) -> DataFrame:
    streams_df = streams_df.drop("thumbnail_url")
    streams_df = trim_string_columns(streams_df)

    streams_df = streams_df.withColumn("viewer_count", col("viewer_count").cast(LongType())).withColumn("is_mature", col("is_mature").cast(BooleanType())).withColumn("started_at", to_timestamp(col("started_at")))

    streams_df = streams_df.withColumn("tags",split( regexp_replace(regexp_replace(col("tags"), r"[\[\]]", ""),r"'", ""),", "))
    stream_tags_df = streams_df.select(col("id").alias("stream_id"),explode(col("tags")).alias("tag"))

    streams_df = streams_df.drop("tags", "tag_ids")
    streams_df = streams_df.withColumn("title",clean_title_udf(col("title")))

    streams_df = streams_df.withColumn("language", lang_name_udf(col("language")))

    streams_df = streams_df.dropDuplicates()
    streams_df = streams_df.dropna(subset=["id", "user_id", "started_at", "viewer_count"])

    return streams_df, stream_tags_df
