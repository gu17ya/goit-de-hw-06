import json

from kafka import KafkaConsumer

from configs import MY_NAME, TOPIC_ALERTS, connection_params

# Читаємо алерти з вихідного топіка, щоб перевірити, що Spark їх записав

consumer = KafkaConsumer(
    TOPIC_ALERTS,
    **connection_params(),
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda v: v.decode("utf-8") if v else None,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=f"{MY_NAME}_streaming_alerts_reader",
)

print(f"Читаємо алерти з '{TOPIC_ALERTS}'. Ctrl+C — зупинити.\n")

try:
    for msg in consumer:
        # Виводимо повідомлення у форматі JSON з відступами
        print(json.dumps(msg.value, indent=2, ensure_ascii=False))
        print("-" * 60)

except KeyboardInterrupt:
    print("\nЧитання алертів зупинено.")

finally:
    consumer.close()
