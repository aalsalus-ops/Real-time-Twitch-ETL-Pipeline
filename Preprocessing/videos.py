from pyspark.sql.functions import col, to_timestamp, regexp_extract
from Preprocessing.utils import clean_title_udf, lang_name_udf, trim_string_columns
from pyspark.sql import DataFrame


def preprocess_videos(videos_df:DataFrame):
    videos_df = trim_string_columns(videos_df)

    videos_df = videos_df.drop('description', 'muted_segments', 'url', 'thumbnail_url')

    videos_df = (videos_df.withColumn("view_count", col("view_count").cast("long")).withColumn("created_at", to_timestamp(col("created_at")))
    .withColumn("published_at", to_timestamp(col("published_at"))).withColumn("duration", regexp_extract(col("duration"), r'(\d+)', 1).cast("int")))

    videos_df = videos_df.withColumn("title", clean_title_udf(col("title")))
    videos_df = videos_df.withColumn("language", lang_name_udf(col("language")))
    videos_df = videos_df.dropDuplicates()
    videos_df = videos_df.dropna(subset=["id", "user_id", "created_at", "view_count"])

    return videos_df
