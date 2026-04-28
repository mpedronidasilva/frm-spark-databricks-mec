"""
docker exec -it spark-master /opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client /opt/bitnami/spark/jobs/app/mod-2-pr-6-complex-transformations2.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc, avg, round, count, max, min

spark = SparkSession.builder.getOrCreate()

restaurants_df = spark.read.json("./storage/mysql/restaurants/01JS4W5A7YWTYRQKDA7F7N95VY.jsonl")
drivers_df = spark.read.json("./storage/postgres/drivers/01JS4W5A74BK7P4BPTJV1D3MHA.jsonl")
orders_df = spark.read.json("./storage/kafka/orders/01JS4W5A7XY65S9Z69BY51BEJ4.jsonl")


# order by eh muito caro! Cuidado!
restaurants_df.groupBy("cuisine_type")\
    .count()\
    .orderBy(desc("count"))
    # .show(5)

cuisine_stats_df = restaurants_df.groupBy("cuisine_type")\
    .agg(
        count("*").alias("count"),
        round(avg("average_rating"), 2).alias("rating"),
        max("average_rating").alias("highest"),
        min("average_rating").alias("lowest")
    )\
    .orderBy(desc("rating"))

############## JOINS #################

restaurants_df.select("name", "cuisine_type")
orders_df.select("order_id", "restaurant_key", "driver_key", "total_amount")

orders_rest_df = orders_df.join(
    restaurants_df,
    orders_df.restaurant_key == restaurants_df.restaurant_id,
    "inner"
)

# orders_rest_df.select("order_id", "name", "cuisine_type", "total_amount").show(5)







spark.stop()
