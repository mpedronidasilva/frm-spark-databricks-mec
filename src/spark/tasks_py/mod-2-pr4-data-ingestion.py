"""
Command to run the script via docker
docker exec -it spark-master /opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client /opt/bitnami/spark/jobs/spark/tasks_py/mod-2-pr4-data-ingestion.py
"""


from pyspark.sql import SparkSession
from pyspark.sql.types import *

spark = SparkSession.builder \
    .getOrCreate()


restaurants_path_json = './storage/mysql/restaurants/01JS4W5A7YWTYRQKDA7F7N95VY.jsonl'
restaurants_df = spark.read \
    .option("multiline", "true") \
    .option("mode", "PERMISSIVE") \
    .json(restaurants_path_json)

# a ideia é não usar muito o inferschema por ter um overhead alto para mtos jsons.
# se possível, definir o schema



restaurants_df.show(truncate=False)

spark.stop()