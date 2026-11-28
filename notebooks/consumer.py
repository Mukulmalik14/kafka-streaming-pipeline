
from kafka import KafkaConsumer
from models import RideDeserializer

consumer = KafkaConsumer(
    'rides_v2',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='ride-consumers-v2',
    value_deserializer=RideDeserializer()
)

print("Waiting for messages...")

try:
    for message in consumer:
        print("Received ride:", message.value)
finally:
    consumer.close()
