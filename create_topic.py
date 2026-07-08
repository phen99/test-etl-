from kafka.admin import KafkaAdminClient, NewTopic

def create_topic(topic_name):
    admin_client = KafkaAdminClient(
        bootstrap_servers="localhost:29092"
    )
    
    topic = NewTopic(
        name=topic_name,
        num_partitions=1,
        replication_factor=1
    )
    
    try:
        admin_client.create_topics([topic])
        print(f"Topic '{topic_name}' created successfully")
    except Exception as e:
        print(f"Error creating topic: {e}")
    finally:
        admin_client.close()

if __name__ == "__main__":
    create_topic("postgres")