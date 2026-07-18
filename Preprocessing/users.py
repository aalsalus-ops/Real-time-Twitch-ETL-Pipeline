from pyspark.sql.functions import col, when
from Preprocessing.utils import clean_title_udf, trim_string_columns
from pyspark.sql import DataFrame

def preprocess_users(users_df: DataFrame) -> DataFrame:
    users_df = users_df.dropDuplicates()
    users_df = trim_string_columns(users_df)

    users_df = users_df.withColumn("has_offline_image", when(col("offline_image_url").isNull(), 0).otherwise(1))
    users_df = users_df.drop("type", "offline_image_url", "profile_image_url")

    users_df = users_df.withColumn("description", clean_title_udf(col("description")))
    users_df = users_df.dropna(subset=["id"])

    return users_df
