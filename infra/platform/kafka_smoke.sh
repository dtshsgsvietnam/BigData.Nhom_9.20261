#!/bin/sh
set -eu
topic=${1:?Specify a fresh wao-platform-smoke topic}
case "$topic" in
  wao-platform-smoke-) echo "Specify a probe suffix" >&2; exit 2;;
  wao-platform-smoke-*[!A-Za-z0-9_-]*) echo "Invalid probe suffix" >&2; exit 2;;
  wao-platform-smoke-*) ;;
  *) echo "Topic must start with wao-platform-smoke-" >&2; exit 2;;
esac
bin=/opt/kafka/bin
case "${2:-}" in
  --reset)
    "$bin/kafka-topics.sh" --bootstrap-server kafka:29092 --delete --if-exists --topic "$topic"
    for attempt in 1 2 3 4 5; do
      topics=$("$bin/kafka-topics.sh" --bootstrap-server kafka:29092 --list)
      if ! printf '%s\n' "$topics" | grep -Fxq "$topic"; then break; fi
      if [ "$attempt" -eq 5 ]; then echo "Lab topic deletion did not finish" >&2; exit 1; fi
      sleep 1
    done
    ;;
  '') ;;
  *) echo "Unknown option" >&2; exit 2;;
esac
"$bin/kafka-topics.sh" --bootstrap-server kafka:29092 --create --topic "$topic" \
  --partitions 1 --replication-factor 1 --config retention.ms=3600000
printf "wao-kafka-probe\n" | "$bin/kafka-console-producer.sh" --bootstrap-server kafka:29092 --topic "$topic"
received=$("$bin/kafka-console-consumer.sh" --bootstrap-server kafka:29092 --topic "$topic" \
  --from-beginning --max-messages 1 --timeout-ms 12000)
test "$received" = wao-kafka-probe
"$bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:19092 --describe --topic "$topic"
printf "PASS topic=%s internal=kafka:29092 external=127.0.0.1:19092\n" "$topic"
