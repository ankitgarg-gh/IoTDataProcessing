# IoT Data Processing with PySpark and Cassandra

from pyspark.sql import SparkSession
from kafka import KafkaConsumer
from cassandra.cluster import Cluster

def main():
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("IoT Data Processing") \
        .getOrCreate()

    # Initialize Kafka consumer
    consumer = KafkaConsumer(
        'iot_topic',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=True
    )

    # Initialize Cassandra connection
    cluster = Cluster(['127.0.0.1'])
    session = cluster.connect('iot_keyspace')

    # Process IoT data
    for message in consumer:
        data = message.value.decode('utf-8')
        print(f"Received IoT data: {data}")
        session.execute("INSERT INTO iot_table (sensor_id, value) VALUES (%s, %s)", (data, 'value'))

    # Stop Spark session
    spark.stop()

if __name__ == "__main__":
    main()
