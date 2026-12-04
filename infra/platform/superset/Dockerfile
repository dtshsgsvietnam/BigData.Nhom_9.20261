FROM apache/superset:6.0.0
USER root
RUN uv pip install --python /app/.venv/bin/python clickhouse-connect==0.8.18
USER superset
