from pyspark.sql.functions import udf, col, trim
from pyspark.sql.types import StringType
import emoji
import unicodedata
import langcodes


def trim_string_columns(df):
    string_cols = [c for c, t in df.dtypes if t == "string"]
    for c in string_cols:
        df = df.withColumn(c, trim(col(c)))
    return df


def load_csv(spark, path):
    return (spark.read.option("header", "true").option("quote", '"').option("escape", '"').option("multiLine", "true").csv(path))


def clean_title(text):
    if not text:
        return None
    cleaned = emoji.replace_emoji(text, replace='')
    cleaned = "".join(
        ch for ch in cleaned
        if not unicodedata.category(ch).startswith('P')
    )
    return cleaned.strip()


clean_title_udf = udf(clean_title, StringType())


def get_lang_name(code):
    if not code:
        return None
    try:
        return langcodes.Language.get(code).display_name()
    except:
        return code


lang_name_udf = udf(get_lang_name, StringType())