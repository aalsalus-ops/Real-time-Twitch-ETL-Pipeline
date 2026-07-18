
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_timestamp
from Preprocessing.utils import clean_title_udf, lang_name_udf, trim_string_columns

def preprocess_clips(clips_df: DataFrame) -> DataFrame:
    clips_df = clips_df.drop('thumbnail_url', 'embed_url', 'url')
    clips_df = trim_string_columns(clips_df)

    clips_df = clips_df.withColumn("view_count", col("view_count").cast("long")).withColumn("created_at", to_timestamp(col("created_at")))

    clips_df = clips_df.drop('vod_offset', 'video_id')
    clips_df = clips_df.withColumn("title", clean_title_udf(col("title")))
    clips_df = clips_df.withColumn("language", lang_name_udf(col("language")))
    clips_df = clips_df.dropDuplicates()
    clips_df = clips_df.dropna(subset=["id", "broadcaster_id", "created_at", "view_count"])

    return clips_df
