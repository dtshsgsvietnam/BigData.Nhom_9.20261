"""Read the PLATFORM smoke record through the listener exposed to the host."""

import argparse
from contextlib import closing
import json

from kafka import KafkaConsumer, TopicPartition


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("topic")
    args = parser.parse_args()
    if not args.topic.startswith("wao-platform-smoke-"):
        parser.error("Select a generated platform smoke topic")
    bootstrap = "127.0.0.1:19092"
    with closing(KafkaConsumer(bootstrap_servers=bootstrap, api_version=(3, 9, 0),
                              consumer_timeout_ms=15000)) as consumer:
        partition = TopicPartition(args.topic, 0)
        consumer.assign([partition])
        consumer.seek_to_beginning(partition)
        record = next(iter(consumer), None)
        if record is None or record.value != b"wao-kafka-probe":
            raise RuntimeError("External listener did not return the smoke record")
        print(json.dumps({"status": "PASS", "bootstrap": bootstrap, "topic": record.topic,
                          "partition": record.partition, "offset": record.offset}, indent=2))
