from Preprocessing.utils import trim_string_columns
from pyspark.sql import DataFrame

def preprocess_top_games(top_games_df: DataFrame) -> DataFrame:
    top_games_df = top_games_df.drop('box_art_url')
    top_games_df = trim_string_columns(top_games_df)
    top_games_df = top_games_df.dropDuplicates()
    top_games_df = top_games_df.dropna(subset=["id", "name"])
    return top_games_df

