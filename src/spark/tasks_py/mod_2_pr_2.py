"""
Command to run the script via docker
docker exec -it spark-master /opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client /opt/bitnami/spark/jobs/spark/tasks_py/mod_2_pr_2.py
"""
from pyspark.sql import SparkSession

# TODO create a Spark session
spark = SparkSession.builder \
    .config("spark.executor.memory", "512m")\
    .config("spark.driver.memory", "1g")\
    .getOrCreate()

# TODO get the Spark context from the session
sc = spark.sparkContext

# TODO context is interesting to acces session ID, how many executors, spark version, number of cores, etc.
print("Spark Version: ", sc.version)
print("App ID: ", sc.applicationId)
print("Cores: ", sc.defaultParallelism)

# TODO create code

# TODO free resources from the session
spark.stop()