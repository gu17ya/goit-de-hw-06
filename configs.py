# Налаштування підключення до Kafka, імена топіків та шляхи до файлів

# ---- Підключення до Kafka ----
# Локальна Kafka у Docker:
#   docker run -d --name kafka -p 9092:9092 apache/kafka:latest
kafka_config = {
    "bootstrap_servers": ["localhost:9092"],
    "security_protocol": "PLAINTEXT",
    "sasl_mechanism": None,
    "username": None,
    "password": None,
}

# ---- Імена топіків ----
MY_NAME = "gu17ya"

# Вхідний топік — той самий, що й у попередньому ДЗ
TOPIC_SENSORS = f"{MY_NAME}_building_sensors"
# Вихідний топік для алертів, знайдених Spark Streaming
TOPIC_ALERTS = f"{MY_NAME}_streaming_alerts"

# ---- Файл з умовами алертів ----
ALERTS_CONDITIONS_PATH = "./alerts_conditions.csv"

# ---- Чекпоінти Spark Streaming ----
CHECKPOINT_DIR = "./checkpoints"


def connection_params():
    """Параметри підключення для kafka-python (KafkaProducer / KafkaConsumer / KafkaAdminClient)."""
    params = {
        "bootstrap_servers": kafka_config["bootstrap_servers"],
        "security_protocol": kafka_config["security_protocol"],
    }
    if kafka_config["security_protocol"].startswith("SASL"):
        params.update(
            sasl_mechanism=kafka_config["sasl_mechanism"],
            sasl_plain_username=kafka_config["username"],
            sasl_plain_password=kafka_config["password"],
        )
    return params


def spark_kafka_options():
    """Ті самі параметри підключення у форматі опцій Spark (kafka.*)."""
    options = {
        "kafka.bootstrap.servers": ",".join(kafka_config["bootstrap_servers"]),
        "kafka.security.protocol": kafka_config["security_protocol"],
    }
    if kafka_config["security_protocol"].startswith("SASL"):
        options["kafka.sasl.mechanism"] = kafka_config["sasl_mechanism"]
        options["kafka.sasl.jaas.config"] = (
            "org.apache.kafka.common.security.plain.PlainLoginModule required "
            f'username="{kafka_config["username"]}" password="{kafka_config["password"]}";'
        )
    return options
