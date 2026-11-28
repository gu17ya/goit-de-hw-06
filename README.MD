# goit-de-hw-06 — Spark Streaming

Потік даних IoT-датчиків з Kafka обробляється за допомогою Spark Structured Streaming: рахуються середні температура та вологість у ковзному вікні, середні значення перевіряються за умовами з `alerts_conditions.csv`, а знайдені алерти записуються у вихідний Kafka-топік.

## Kafka

Локальна Kafka у Docker (параметри підключення — у `configs.py`):

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
```

## Структура

| Файл | Призначення |
|---|---|
| `configs.py` | підключення до Kafka, імена топіків, шляхи |
| `create_topics.py` | створення вхідного та вихідного топіків |
| `sensor_producer.py` | 1. генерація даних одного датчика → `gu17ya_building_sensors` |
| `spark_streaming_alerts.py` | 2–5. агрегація, cross join з умовами, запис алертів → `gu17ya_streaming_alerts` |
| `alerts_reader.py` | перевірка: читання алертів з вихідного топіка |
| `alerts_conditions.csv` | умови алертів (мін./макс. температура та вологість, код, повідомлення) |

## Запуск

```bash
pip install pyspark==4.0.4 kafka-python
python create_topics.py              # 1 раз
python sensor_producer.py            # термінал 1 — датчик №1
python sensor_producer.py            # термінал 2 — датчик №2
python spark_streaming_alerts.py     # термінал 3
python alerts_reader.py              # термінал 4
```

## Логіка

1. **Генерація даних.** Кожен запуск `sensor_producer.py` — окремий датчик з постійним випадковим ID. Кожні 2 с відправляється `sensor_id`, `timestamp`, `temperature` (25–45 °C), `humidity` (15–85 %). Щоб середні значення помітно змінювались, датчик кожні ~40 с обирає новий базовий рівень показників.
2. **Агрегація.** `withWatermark("timestamp", "10 seconds")` + `window("timestamp", "1 minute", "30 seconds")` → середні `t_avg` і `h_avg` для кожного вікна.
3. **Умови алертів** зчитуються з `alerts_conditions.csv` як статичний DataFrame. Значення `-999` означає, що межа не використовується.
4. **Визначення алертів.** Потік середніх значень поєднується з умовами через `crossJoin`, після чого фільтруються пари, де `t_avg` і `h_avg` потрапляють у межі умови.
5. **Запис у Kafka.** Алерт серіалізується в JSON (`window`, `t_avg`, `h_avg`, `code`, `message`, `timestamp`) і записується в топік `gu17ya_streaming_alerts`.

## Скриншоти

### 1. Два датчики працюють одночасно
![](screenshots/p1_sensors.png)

### 2. Алерти, знайдені Spark Streaming
![](screenshots/p2_spark_alerts.png)

### 3. Алерти у вихідному Kafka-топіку
![](screenshots/p3_alerts_topic.png)
