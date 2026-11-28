from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import MY_NAME, TOPIC_SENSORS, TOPIC_ALERTS, connection_params

# Створюємо топіки: вхідний (дані датчиків) і вихідний (алерти)
admin_client = KafkaAdminClient(**connection_params())

topics = [
    NewTopic(name=TOPIC_SENSORS, num_partitions=2, replication_factor=1),
    NewTopic(name=TOPIC_ALERTS, num_partitions=2, replication_factor=1),
]

for topic in topics:
    try:
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"Топік '{topic.name}' успішно створено.")
    except TopicAlreadyExistsError:
        print(f"Топік '{topic.name}' вже існує.")
    except Exception as e:
        print(f"Помилка під час створення топіка '{topic.name}': {e}")

print("\nНаші топіки:")
[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]

admin_client.close()
