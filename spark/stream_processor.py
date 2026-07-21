from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType
from pyspark.sql.functions import from_json


spark = SparkSession.builder \
    .appName("Ecommerce Stream Processor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,org.postgresql:postgresql:42.7.3") \
    .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC") \
    .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC") \
    .getOrCreate()


df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "transactions") \
    .load()



schema = StructType([
    StructField("order_id", StringType()),
    StructField("product_name", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", DoubleType()),
    StructField("discount", DoubleType()),
    StructField("amount", DoubleType()),
    StructField("customer_id", StringType()),
    StructField("payment_method", StringType()),
    StructField("payment_date", TimestampType()),
    StructField("city", StringType())
])

parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5433/e_commerce") \
        .option("driver", "org.postgresql.Driver") \
        .option("dbtable", "orders") \
        .option("user", "postgres") \
        .option("password", "postgres") \
        .mode("append") \
        .save()

query = parsed_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .start()

query.awaitTermination()