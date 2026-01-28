# Real-time Streaming Project

Event-driven data pipeline using Apache Kafka for real-time data streaming and Apache Spark Structured Streaming for processing. Demonstrates building a scalable streaming architecture for handling high-velocity data.

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Sources   │────▶│    Kafka    │────▶│    Spark    │────▶│  Sinks      │
│             │     │   Topics    │     │  Streaming  │     │             │
│ • Web Events│     │             │     │             │     │ • Dashboard │
│ • IoT Data  │     │ • events    │     │ • Process   │     │ • Database  │
│ • API Calls │     │ • purchases │     │ • Aggregate │     │ • Alerts    │
│ • Logs      │     │ • logs      │     │ • Enrich    │     │ • S3        │
└─────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
```

## Features

- ⚡ **Real-time Processing**: Sub-second latency for event processing
- 🔄 **Fault Tolerance**: Exactly-once processing semantics
- 📊 **Windowing**: Tumbling, sliding, and session windows
- 💾 **State Management**: Stateful aggregations and joins
- 🚨 **Alerting**: Real-time anomaly detection and alerts
- 📈 **Scalability**: Horizontally scalable architecture

## Technology Stack

- **Apache Kafka**: Distributed event streaming platform
- **Apache Spark**: Stream processing engine
- **Python**: Producer and consumer applications
- **Zookeeper**: Kafka coordination (for Kafka < 3.0)
- **Redis**: State store and caching

## Project Structure

```
03-realtime-streaming/
├── producers/                 # Kafka producers
│   ├── web_events_producer.py
│   ├── transactions_producer.py
│   └── iot_sensor_producer.py
├── consumers/                 # Kafka consumers
│   ├── batch_consumer.py
│   └── stream_consumer.py
├── streaming/                 # Spark streaming jobs
│   ├── event_aggregation.py
│   ├── anomaly_detection.py
│   ├── user_behavior.py
│   └── real_time_dashboard.py
├── config/                    # Configuration files
│   ├── kafka_config.yaml
│   ├── spark_config.yaml
│   └── topics.yaml
├── tests/                     # Unit tests
├── docker/                    # Docker setup
│   ├── docker-compose.yml
│   └── Dockerfile
└── notebooks/                 # Jupyter notebooks
    └── stream_analysis.ipynb
```

## Setup Instructions

### 1. Start Kafka Cluster

```bash
cd 03-realtime-streaming
docker-compose up -d kafka zookeeper
```

### 2. Create Topics

```bash
# Create Kafka topics
docker exec -it kafka kafka-topics --create \
  --topic web_events \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092

docker exec -it kafka kafka-topics --create \
  --topic transactions \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092

docker exec -it kafka kafka-topics --create \
  --topic alerts \
  --partitions 1 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### 3. Install Python Dependencies

```bash
pip install kafka-python pyspark redis
```

### 4. Run Producer

```bash
python producers/web_events_producer.py
```

### 5. Run Spark Streaming Job

```bash
spark-submit --master local[*] \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  streaming/event_aggregation.py
```

## Kafka Topics

| Topic | Partitions | Replication | Retention | Purpose |
|-------|-----------|-------------|-----------|---------|
| web_events | 3 | 1 | 7 days | User web events |
| transactions | 3 | 1 | 30 days | Transaction data |
| iot_sensors | 6 | 2 | 1 day | IoT sensor readings |
| alerts | 1 | 1 | 1 day | Real-time alerts |
| aggregated_metrics | 3 | 1 | 30 days | Aggregated metrics |

## Streaming Jobs

### Event Aggregation

Aggregates events in real-time windows:

```python
# Tumbling window - 1 minute
events.groupBy(
    window("timestamp", "1 minute"),
    "event_type"
).count()

# Sliding window - 5 minutes, slide 1 minute
events.groupBy(
    window("timestamp", "5 minutes", "1 minute"),
    "user_id"
).agg(
    sum("revenue").alias("total_revenue")
)
```

### Anomaly Detection

Detects unusual patterns:

```python
# Z-score anomaly detection
mean = df.agg(avg("value")).collect()[0][0]
stddev = df.agg(stddev("value")).collect()[0][0]
threshold = 3

anomalies = df.filter(
    abs(col("value") - mean) / stddev > threshold
)
```

## Producer Examples

### Web Events Producer

```python
from kafka import KafkaProducer
import json
import random

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

events = ['page_view', 'click', 'add_to_cart', 'purchase']

while True:
    event = {
        'event_id': str(uuid.uuid4()),
        'user_id': f'user_{random.randint(1, 1000)}',
        'event_type': random.choice(events),
        'timestamp': datetime.now().isoformat(),
        'page': random.choice(['home', 'product', 'checkout'])
    }
    producer.send('web_events', value=event)
    time.sleep(random.uniform(0.1, 1))
```

### Transaction Producer

```python
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

transaction = {
    'transaction_id': str(uuid.uuid4()),
    'user_id': 'user_123',
    'amount': 99.99,
    'currency': 'USD',
    'timestamp': datetime.now().isoformat()
}

producer.send('transactions', value=transaction)
producer.flush()
```

## Consumer Examples

### Basic Consumer

```python
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'web_events',
    bootstrap_servers=['localhost:9092'],
    value_deserializer=lambda m: json.loads(m.decode('utf-8'),
    auto_offset_reset='earliest',
    enable_auto_commit=True
)

for message in consumer:
    event = message.value
    print(f"Received: {event}")
```

### Spark Streaming Consumer

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window

spark = SparkSession.builder \
    .appName("EventStreaming") \
    .getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "web_events") \
    .load()

# Process stream
query = df.writeStream \
    .format("console") \
    .option("truncate", "false") \
    .start()

query.awaitTermination()
```

## Window Operations

### Tumbling Window

```python
# Non-overlapping, fixed-size windows
df.groupBy(
    window(col("timestamp"), "1 minutes")
).count()
```

### Sliding Window

```python
# Overlapping windows
df.groupBy(
    window(col("timestamp"), "5 minutes", "1 minutes")
).agg(sum("amount").alias("total_amount"))
```

### Session Window

```python
# Dynamic windows based on activity gaps
df.groupBy(
    session_window(col("timestamp"), "10 minutes")
).agg(count("*").alias("events_in_session"))
```

## Watermarking

Handle late data:

```python
df.withWatermark(
    "timestamp", "10 minutes"
).groupBy(
    window(col("timestamp"), "5 minutes"),
    "category"
).count()
```

## State Management

### Map State

```python
# Track per-user state
state_spec = StateSpec.mapState(
    user_state_encoder,
    user_state_decoder
)

df.mapGroupsWithState(
    state_spec,
    TimeoutProcessingTimeTimeout
)
```

### Aggregation State

```python
# Running aggregations
df.groupByKey("user_id") \
  .agg(
    sum("amount").alias("total_amount"),
    count("*").alias("transaction_count")
  )
```

## Monitoring

### Kafka Metrics

```bash
# List topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Describe topic
docker exec -it kafka kafka-topics --describe --topic web_events --bootstrap-server localhost:9092

# Consumer group lag
docker exec -it kafka kafka-consumer-groups --describe --group my-group --bootstrap-server localhost:9092
```

### Spark UI

Access Spark UI at: http://localhost:4040

### JMX Metrics

Enable JMX for monitoring:

```bash
export KAFKA_JMX_OPTS="-Dcom.sun.management.jmxremote \
  -Dcom.sun.management.jmxremote.authenticate=false \
  -Dcom.sun.management.jmxremote.ssl=false \
  -Dcom.sun.management.jmxremote.port=9999"
```

## Performance Tuning

### Kafka Tuning

```yaml
# Producer
acks: all
compression.type: snappy
batch.size: 32768
linger.ms: 10

# Consumer
fetch.min.bytes: 1024
fetch.max.wait.ms: 500
max.poll.records: 500
```

### Spark Tuning

```python
# Configure Spark
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.conf.set("spark.streaming.backpressure.enabled", "true")
spark.conf.set("spark.streaming.kafka.maxRatePerPartition", "1000")
```

## Testing

```bash
# Unit tests
pytest tests/

# Integration tests with testcontainers
pytest tests/integration/
```

## Troubleshooting

### Consumer Lag

```bash
# Check lag
kafka-consumer-groups --describe --group my-group
```

### Rebalance Issues

- Increase `session.timeout.ms`
- Reduce `max.poll.interval.ms`
- Check consumer heartbeat

### Spark Backpressure

Enable backpressure:
```python
spark.conf.set("spark.streaming.backpressure.enabled", "true")
```

## Extension Ideas

- [ ] Add Kafka Streams for complex event processing
- [ ] Implement exactly-once semantics
- [ ] Add schema registry (Avro/Protobuf)
- [ ] Implement custom state store
- [ ] Add machine learning model scoring

## License

MIT
