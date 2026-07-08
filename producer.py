from kafka import KafkaProducer
import json
import time

def create_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:29092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )

def send_message(producer, topic, message):
    try:
        future = producer.send(topic, message)
        producer.flush()
        future.get(timeout=60)
        print(f"Message sent successfully: {message}")
    except Exception as e:
        print(f"Error sending message: {e}")

if __name__ == "__main__":
    producer = create_producer()
    
    # Send sample messages
    for i in range(5):
        message = {"number": i, "timestamp": time.time()}
        send_message(producer, "test-topic", message)
        time.sleep(1)
    
    producer.close()