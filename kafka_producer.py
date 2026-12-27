import time
import json
import os
from kafka import KafkaProducer

def stream_to_kafka(file_path, topic="engine_sensor_data", bootstrap_servers="localhost:9092"):
    print(f"Connecting to Kafka at {bootstrap_servers}...")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: str(v).encode('utf-8')
    )
    
    print(f"Streaming data from {file_path} to topic '{topic}'...")
    
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
                
            # Send raw space-separated line as string (just like the original text files)
            producer.send(topic, value=line)
            producer.flush()
            
            # Simulate real-time streaming delay (e.g., 100ms per row)
            time.sleep(0.1)
            
    print("Stream completed.")

if __name__ == "__main__":
    # Test data path
    test_file = "Data/raw/NASA/test_FD002.txt"
    if os.path.exists(test_file):
        stream_to_kafka(test_file)
    else:
        print(f"Error: {test_file} not found!")
