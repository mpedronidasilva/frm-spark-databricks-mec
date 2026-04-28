"""
docker exec -it spark-master /opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client /opt/bitnami/spark/jobs/app/mod-2-pr-14-data-ingestion2.py
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .config("spark.sql.warehouse.dir", "/opt/bitnami/spark/jobs/app/warehouse") \
    .config("spark.hadoop.fs.permissions.umask-mode", "000") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
spark.sql("SET spark.sql.echo=true")

# TODO 1: read data using SQL

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW restaurants
    USING json
    OPTIONS (path "./storage/mysql/restaurants/01JS4W5A7YWTYRQKDA7F7N95VY.jsonl")
""")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW drivers
    USING json
    OPTIONS (path "./storage/postgres/drivers/01JS4W5A74BK7P4BPTJV1D3MHA.jsonl")
""")

spark.sql("""
    CREATE OR REPLACE TEMPORARY VIEW orders
    USING json
    OPTIONS (path "./storage/kafka/orders/01JS4W5A7XY65S9Z69BY51BEJ4.jsonl")
""")

# spark.sql("DESCRIBE restaurants").show(truncate=False)
# spark.sql("DESCRIBE drivers").show(truncate=False)
# spark.sql("DESCRIBE orders").show(truncate=False)

# spark.sql("SELECT * FROM restaurants").show(truncate=False)

# TODO 2: querying data using SQL

# possibilidade de se fazer queries usando spark.sql ("""SELECT......""") e depois exibir em tela
# ou pode-se criar outras views e seguir com o desenvolvimento

# TODO 3: creating global and permanent objects

# também é possível criar views globais e permanentes que podem ser acessadas por outras sessões
# são as global temp views e as tables

# TODO 4: working with schemas & data types

# pode-se criar databases também por meio de:
spark.sql("CREATE DATABASE IF NOT EXISTS ubereats")

# spark.sql("DROP TABLE IF EXISTS ubereats.restaurants")
# spark.sql("DROP TABLE IF EXISTS ubereats.drivers")
# spark.sql("DROP TABLE IF EXISTS ubereats.orders")

# # isso permite que crie tables as select CTAS mesmo que o diretório já exista e não esteja vazio
spark.conf.set("spark.sql.legacy.allowNonEmptyLocationInCTAS", "true")


# spark.sql("""
#     CREATE EXTERNAL TABLE ubereats.restaurants 
#     USING parquet
#     LOCATION './restaurants'
#     AS SELECT * FROM restaurants
#     """)

# spark.sql("""
#     CREATE EXTERNAL TABLE ubereats.drivers 
#     USING parquet
#     LOCATION './drivers'
#     AS SELECT * FROM drivers
#     """)

# spark.sql("""
#     CREATE EXTERNAL TABLE ubereats.orders 
#     USING parquet
#     LOCATION './orders'
#     AS SELECT * FROM orders
#     """)

# TODO 5: exploring catalog with SQL

spark.sql("SHOW TABLES IN ubereats").show(truncate=False)