from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

from configs import (
    TOPIC_SENSORS,
    TOPIC_ALERTS,
    ALERTS_CONDITIONS_PATH,
    CHECKPOINT_DIR,
    spark_kafka_options,
)

# Створюємо сесію Spark з конектором до Kafka.
# Версія конектора має збігатися з версією Spark (4.0.4) та Scala (2.13).
spark = SparkSession.builder \
    .appName("goit-de-hw-06") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.4") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

kafka_options = spark_kafka_options()


# ============================================================
# 1. Читання потоку даних датчиків з Kafka
# ============================================================

# Схема JSON-повідомлення від датчика
sensor_schema = StructType([
    StructField("sensor_id", IntegerType()),
    StructField("timestamp", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
])

raw_stream = spark.readStream \
    .format("kafka") \
    .options(**kafka_options) \
    .option("subscribe", TOPIC_SENSORS) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# Kafka віддає value у байтах: перетворюємо на рядок, розбираємо JSON,
# а timestamp з рядка перетворюємо на тип timestamp (потрібен для вікон і watermark)
sensors_df = raw_stream \
    .select(F.from_json(F.col("value").cast("string"), sensor_schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", F.to_timestamp("timestamp"))


# ============================================================
# 2. Агрегація: sliding window 1 хв, крок 30 с, watermark 10 с
# ============================================================

avg_df = sensors_df \
    .withWatermark("timestamp", "10 seconds") \
    .groupBy(F.window("timestamp", "1 minute", "30 seconds")) \
    .agg(
        F.avg("temperature").alias("t_avg"),
        F.avg("humidity").alias("h_avg"),
    )


# ============================================================
# 3. Параметри алертів з файлу alerts_conditions.csv
# ============================================================

# Статичний DataFrame: мінімальні/максимальні значення, код і повідомлення алерту.
# Значення -999 означає, що межа для цього алерту не використовується.
conditions_df = spark.read.csv(ALERTS_CONDITIONS_PATH, header=True, inferSchema=True)

print("Умови алертів:")
conditions_df.show(truncate=False)


# ============================================================
# 4. Визначення алертів: cross join + фільтрація
# ============================================================

def in_range(value_col, min_col, max_col):
    """Значення підпадає під умову, якщо межа не задана (-999) або значення за межею."""
    return (
        ((F.col(min_col) == -999) | (F.col(value_col) >= F.col(min_col)))
        & ((F.col(max_col) == -999) | (F.col(value_col) <= F.col(max_col)))
    )


# Кожне вікно з середніми значеннями поєднуємо з кожною умовою (cross join),
# а потім залишаємо лише ті пари, де середні значення підпадають під умову
alerts_df = avg_df.crossJoin(conditions_df) \
    .where(
        in_range("t_avg", "temperature_min", "temperature_max")
        & in_range("h_avg", "humidity_min", "humidity_max")
    ) \
    .select(
        F.col("window"),
        F.col("t_avg"),
        F.col("h_avg"),
        F.col("code").cast("string").alias("code"),
        F.col("message"),
        F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("timestamp"),
    )


# ============================================================
# 5. Запис алертів у вихідний Kafka-топік
# ============================================================

# Kafka приймає key/value у вигляді рядків або байтів:
# key — код алерту, value — увесь алерт у форматі JSON
kafka_out_df = alerts_df.select(
    F.col("code").alias("key"),
    F.to_json(F.struct("window", "t_avg", "h_avg", "code", "message", "timestamp")).alias("value"),
)

kafka_query = kafka_out_df.writeStream \
    .format("kafka") \
    .options(**kafka_options) \
    .option("topic", TOPIC_ALERTS) \
    .option("checkpointLocation", f"{CHECKPOINT_DIR}/alerts_to_kafka") \
    .outputMode("update") \
    .trigger(processingTime="10 seconds") \
    .start()

# Додатково виводимо алерти в консоль — для наочності та скриншотів
console_query = alerts_df.writeStream \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", f"{CHECKPOINT_DIR}/alerts_to_console") \
    .outputMode("update") \
    .trigger(processingTime="10 seconds") \
    .start()

print(f"Стрімінг запущено: '{TOPIC_SENSORS}' -> '{TOPIC_ALERTS}'. Ctrl+C — зупинити.")

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nЗупинка стрімінгу...")
    kafka_query.stop()
    console_query.stop()
    spark.stop()
