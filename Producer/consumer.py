from confluent_kafka import Consumer, KafkaException
import json

# Provera slanja
consumer = Consumer({
    'bootstrap.servers': 'localhost:29092',
    'group.id': 'vehicle_group',
    'auto.offset.reset': 'earliest'
})

consumer.subscribe(['novisad-emission', 'novisad-fcd'])

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        print(f"Primljena poruka: {msg.value().decode('utf-8')}, Ključ: {msg.key().decode('utf-8')}")
finally:
    consumer.close()