import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

from configs import TOPIC_SENSORS, connection_params

# 1. Генерація потоку даних
# Один запуск скрипту = один датчик. Для декількох датчиків запустіть скрипт у декількох терміналах.

# ID датчика — випадкове число, постійне протягом одного запуску
sensor_id = random.randint(1000, 9999)

# Щоб середні значення за хвилину помітно змінювались (і спрацьовували алерти),
# датчик кожні ~40 секунд обирає новий "базовий" рівень, а кожне вимірювання —
# це базовий рівень плюс невеликий шум. Усі значення залишаються в межах діапазонів:
# температура 25–45 °C, вологість 15–85 %.
REGIME_SECONDS = 40

producer = KafkaProducer(
    **connection_params(),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda v: str(v).encode("utf-8"),
)

print(f"Датчик {sensor_id} запущено. Відправка даних у топік '{TOPIC_SENSORS}'. Ctrl+C — зупинити.\n")

regime_started = 0
base_t = base_h = None

try:
    while True:
        # Час змінити базовий рівень
        if time.time() - regime_started > REGIME_SECONDS:
            base_t = random.uniform(25, 45)
            base_h = random.uniform(15, 85)
            regime_started = time.time()

        data = {
            "sensor_id": sensor_id,
            "timestamp": datetime.now().isoformat(timespec="seconds"),
            # базовий рівень ± шум, обмежений допустимим діапазоном
            "temperature": round(min(45, max(25, base_t + random.uniform(-2, 2))), 2),
            "humidity": round(min(85, max(15, base_h + random.uniform(-5, 5))), 2),
        }

        producer.send(TOPIC_SENSORS, key=sensor_id, value=data)
        producer.flush()
        print(f"Відправлено: {data}")

        time.sleep(2)

except KeyboardInterrupt:
    print(f"\nДатчик {sensor_id} зупинено.")

finally:
    producer.close()
