from kafka import KafkaProducer
import json
import time
import argparse
import csv

def send_transactions(bootstrap_servers, topic, input_file, rate):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    with open(input_file, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            producer.send(topic, row)
            producer.flush()
            time.sleep(1.0 / rate)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--input-file", required=True)
    parser.add_argument("--rate", type=int, default=1000)
    args = parser.parse_args()

    send_transactions(
        args.bootstrap_servers,
        args.topic,
        args.input_file,
        args.rate
    )