#!/bin/sh
set -eu

topic=${1:?Specify a new wao-replay topic}
case "$topic" in
  wao-replay-|wao-replay-*[!A-Za-z0-9_.-]*) echo "Invalid replay topic" >&2; exit 2;;
  wao-replay-*) ;;
  *) echo "Use a dedicated wao-replay- topic" >&2; exit 2;;
esac

bin=/opt/kafka/bin
"$bin/kafka-topics.sh" --bootstrap-server kafka:29092 --create --topic "$topic" \
  --partitions 4 --replication-factor 1 --config cleanup.policy=delete \
  --config retention.ms=-1 --config retention.bytes=-1
"$bin/kafka-topics.sh" --bootstrap-server kafka:29092 --describe --topic "$topic"
