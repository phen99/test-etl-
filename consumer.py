from kafka import KafkaConsumer
import json

def create_consumer(topic):
    return KafkaConsumer(
        topic,
        bootstrap_servers=['localhost:29092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='my-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

def consume_messages(consumer):
    try:
        for message in consumer:
            print(f"Received message: {message.value}")
    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()

if __name__ == "__main__":
    consumer = create_consumer("postgres")
    consume_messages(consumer)