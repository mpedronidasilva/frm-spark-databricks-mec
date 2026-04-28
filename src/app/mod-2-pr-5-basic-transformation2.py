"""
docker exec -it spark-master /opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client /opt/bitnami/spark/jobs/app/mod-2-pr-5-basic-transformation2.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, upper, when

spark = SparkSession.builder.getOrCreate()

df_rest = spark.read.json("./storage/mysql/restaurants/01JS4W5A7YWTYRQKDA7F7N95VY.jsonl")

df_basic_select_rest = df_rest.select("cuisine_type", "num_reviews", "opening_time", "closing_time")
df_basic_select_rest_col = df_rest.select(
                            col("cuisine_type"),
                            col("num_reviews"),
                            col("opening_time"),
                            col("closing_time")
)   

df_renamed_rest = df_rest.withColumnRenamed("name", "restaurant")\
     .withColumnRenamed("num_reviews", "reviews")\
     .withColumnRenamed("cuisine_type", "cuisine")\
     .withColumnRenamed("opening_time", "open")\
     .withColumnRenamed("closing_time", "close")


df_high_rated_rest = df_rest.filter(col("num_reviews") > 1000)
# df_high_rated_rest.select("name", "cuisine_type").show(5)

df_italian = df_rest.filter(col("cuisine_type") == "Italian")
# df_italian.show(5)

df_most_popular = df_rest.filter("num_reviews > 3000")
# print(df_most_popular.count())

good_italian_rest = df_rest.filter((col("cuisine_type") == "Italian") & (col("num_reviews") > 1000))
# good_italian_rest.select("name", "num_reviews").orderBy(col("num_reviews").desc()).show(5)

df_upper_case_rest = df_rest.select(upper(col("name")).alias("restaurant"), upper(col("cuisine_type")).alias("cuisine"))
# df_upper_case_rest.show(5)

df_categorized_rest = df_rest.withColumn("category",
                                         when(col("average_rating") >= 4.5 , "very good")\
                                         .when(col("average_rating") >= 4.0, "good")\
                                         .when(col("average_rating") >= 3.5, "average")\
                                         .when(col("average_rating") >= 3.0, "below average")\
                                         .otherwise("poor"))

# df_categorized_rest.select("name", "average_rating", "category").show(5)

df_rest_drop = df_rest.drop("city", "country", "name")
# print(df_rest_drop.columns)
# df_rest_drop.show(5)
spark.stop()
