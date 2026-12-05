"""Publish one validated ClickHouse partition while preserving prior runs."""

from uuid import uuid4

from serving.load_history import require


def publish_partition(client, table, partition, params, expected, inspect, insert):
    current = inspect(table)
    if current["rows"]:
        require(current == expected, "Existing run differs from finalized artifact")
        return "ALREADY_PUBLISHED"

    stage = f"{table}_stage_{uuid4().hex}"
    client(f"CREATE TABLE {stage} AS {table}")
    try:
        insert(stage)
        require(inspect(stage) == expected, "Staging output differs from the finalized artifact or contract")
        client(f"ALTER TABLE {table} REPLACE PARTITION tuple({partition}) FROM {stage}", params=params)
        require(inspect(table) == expected, "Published partition differs from the verified stage")
        return "PUBLISHED"
    finally:
        client(f"DROP TABLE IF EXISTS {stage}")
