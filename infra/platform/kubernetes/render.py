"""Render WAO's namespaced Kubernetes resources without embedding credentials."""

import argparse
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def render(namespace, image_prefix, tag, workers, storage_class, workspace_size, require_distinct_nodes,
           minio_size="32Gi", kafka_size="16Gi", clickhouse_size="24Gi", runner_memory="8Gi"):
    items = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}}]

    def add(kind, name, *, api="v1", **body):
        items.append({"apiVersion": api, "kind": kind,
                      "metadata": {"name": name, "namespace": namespace}, **body})

    def image(name):
        return f"{image_prefix}/{name}:{tag}" if image_prefix else f"{name}:{tag}"

    def claim(name, size):
        spec = {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": size}}}
        if storage_class is not None:
            spec["storageClassName"] = storage_class
        add("PersistentVolumeClaim", name, spec=spec)

    def persistent_mount(name, path):
        return ({"name": name, "persistentVolumeClaim": {"claimName": name}},
                {"name": name, "mountPath": path})

    def config_mount(name, path):
        return ({"name": name, "configMap": {"name": name}},
                {"name": name, "mountPath": path, "readOnly": True})

    def secret_mount(name, path):
        return ({"name": name, "secret": {"secretName": name}},
                {"name": name, "mountPath": path, "readOnly": True})

    def secret_env(name, secret, key):
        return {"name": name, "valueFrom": {"secretKeyRef": {"name": secret, "key": key}}}

    def app(name, image_name, command, *, ports=None, env=None, secret=None, mounts=(),
            replicas=1, mem="1Gi", cpu="1", group=None, probe=None, env_extra=()):
        labels = {"app.kubernetes.io/name": name, "app.kubernetes.io/part-of": "wao"}
        container = {
            "name": name, "image": image_name, "imagePullPolicy": "IfNotPresent", "command": command,
            "resources": {"requests": {"cpu": "100m", "memory": "256Mi"},
                          "limits": {"cpu": cpu, "memory": mem}},
            "env": [{"name": key, "value": value} for key, value in (env or {}).items()] + list(env_extra),
        }
        pod = {"automountServiceAccountToken": False, "enableServiceLinks": False, "containers": [container]}
        if secret:
            container["envFrom"] = [{"secretRef": {"name": secret}}]
        if mounts:
            volumes, volume_mounts = zip(*mounts)
            pod["volumes"] = list(volumes)
            container["volumeMounts"] = list(volume_mounts)
        if ports:
            container["ports"] = [{"name": key, "containerPort": port} for key, port in ports.items()]
            add("Service", name, spec={"selector": labels,
                                       "ports": [{"name": key, "port": port, "targetPort": key}
                                                 for key, port in ports.items()]})
        if probe:
            container["readinessProbe"] = {"tcpSocket": {"port": probe}, "periodSeconds": 5}
        if group is not None:
            pod["securityContext"] = {"fsGroup": group}
        if name == "spark-worker":
            term = {"labelSelector": {"matchLabels": labels}, "topologyKey": "kubernetes.io/hostname"}
            anti_affinity = ({"requiredDuringSchedulingIgnoredDuringExecution": [term]} if require_distinct_nodes else
                             {"preferredDuringSchedulingIgnoredDuringExecution": [{"weight": 100, "podAffinityTerm": term}]})
            pod["affinity"] = {"podAntiAffinity": anti_affinity}
        spec = {"replicas": replicas, "selector": {"matchLabels": labels},
                "template": {"metadata": {"labels": labels}, "spec": pod}}
        spec["strategy"] = {"type": "Recreate"}
        add("Deployment", name, api="apps/v1", spec=spec)

    add("ConfigMap", "wao-sql", data={path.name: path.read_text(encoding="utf-8")
                                      for path in sorted((ROOT / "serving/sql").glob("00*.sql"))})
    add("ConfigMap", "wao-superset", data={name: (HERE.parent / "superset" / name).read_text(encoding="utf-8")
                                          for name in ("start.sh", "superset_config.py")})
    add("ConfigMap", "wao-kafka", data={"kafka_replay_topic.sh":
        (HERE.parent / "kafka_replay_topic.sh").read_text(encoding="utf-8")})

    for name, size in (("minio-data", minio_size), ("kafka-data", kafka_size),
                       ("clickhouse-data", clickhouse_size), ("superset-home", "2Gi"),
                       ("wao-workspace", workspace_size)):
        claim(name, size)

    app("minio", image("wao-minio"), ["/usr/local/bin/minio", "server", "/data", "--console-address", ":9001"],
        ports={"s3": 9000, "console": 9001}, mounts=(persistent_mount("minio-data", "/data"),),
        env_extra=[secret_env(key, "wao-admin", f"WAO_{key}") for key in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")],
        group=1000, mem="2Gi", probe="s3")
    app("kafka", "apache/kafka:3.9.1", ["/etc/kafka/docker/run"], ports={"broker": 29092},
        env={"CLUSTER_ID": "MkU3OEVBNTcwNTJENDM2Qk", "KAFKA_NODE_ID": "1",
             "KAFKA_PROCESS_ROLES": "broker,controller", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
             "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@kafka:29093",
             "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
             "KAFKA_LISTENERS": "INTERNAL://:29092,CONTROLLER://:29093",
             "KAFKA_ADVERTISED_LISTENERS": "INTERNAL://kafka:29092", "KAFKA_INTER_BROKER_LISTENER_NAME": "INTERNAL",
             "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
             "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
             "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false", "KAFKA_LOG_DIRS": "/var/lib/kafka/data",
             "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m"},
        mounts=(persistent_mount("kafka-data", "/var/lib/kafka/data"), config_mount("wao-kafka", "/platform")),
        group=1000, probe="broker")
    # The combined broker/controller uses the same routable service for quorum discovery.
    kafka_service = next(item for item in items if item["kind"] == "Service" and item["metadata"]["name"] == "kafka")
    kafka_service["spec"]["publishNotReadyAddresses"] = True
    kafka_service["spec"]["ports"].append({"name": "controller", "port": 29093, "targetPort": 29093})

    app("clickhouse", "clickhouse/clickhouse-server:25.8.1.5101", ["/entrypoint.sh"], ports={"http": 8123},
        env={"CLICKHOUSE_DB": "wao", "CLICKHOUSE_USER": "wao_admin", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT": "1"},
        env_extra=[secret_env("CLICKHOUSE_PASSWORD", "wao-admin", "WAO_CLICKHOUSE_PASSWORD")],
        mounts=(persistent_mount("clickhouse-data", "/var/lib/clickhouse"),
                config_mount("wao-sql", "/docker-entrypoint-initdb.d")), mem="3Gi", cpu="2", probe="http")
    app("superset", image("wao-superset"), ["/bin/sh", "/platform/start.sh"], ports={"http": 8088},
        env={"SUPERSET_CONFIG_PATH": "/platform/superset_config.py"},
        env_extra=[secret_env("SUPERSET_SECRET_KEY", "wao-admin", "WAO_SUPERSET_SECRET_KEY"),
                   secret_env("WAO_SUPERSET_ADMIN_PASSWORD", "wao-admin", "WAO_SUPERSET_ADMIN_PASSWORD")],
        mounts=(persistent_mount("superset-home", "/app/superset_home"), config_mount("wao-superset", "/platform")),
        group=1000, mem="2Gi", probe="http")

    spark_class = "/opt/spark/bin/spark-class"
    pod_ip = {"name": "SPARK_LOCAL_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}
    app("spark-master", image("wao-jobs"), [spark_class, "org.apache.spark.deploy.master.Master"],
        ports={"spark": 7077, "ui": 8080}, env_extra=[pod_ip], probe="spark")
    app("spark-worker", image("wao-jobs"), [spark_class, "org.apache.spark.deploy.worker.Worker",
        "--cores", "1", "--memory", "2g", "spark://spark-master:7077"],
        env_extra=[pod_ip], secret="wao-spark-access", replicas=workers, mem="3Gi", cpu="2")
    app("wao-runner", image("wao-jobs"), ["sleep", "infinity"], ports={"driver": 7078, "blocks": 7079},
        secret="wao-spark-access", mounts=(persistent_mount("wao-workspace", "/workspace"),
                  secret_mount("wao-serving", "/secrets/serving"), secret_mount("wao-run-access", "/secrets/run")),
        group=185, mem=runner_memory, cpu="4")
    return {"apiVersion": "v1", "kind": "List", "items": items}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", default="wao")
    parser.add_argument("--image-prefix", default="")
    parser.add_argument("--tag", required=True)
    parser.add_argument("--workers", type=int, default=2, choices=range(1, 9), metavar="1..8")
    parser.add_argument("--storage-class")
    parser.add_argument("--workspace-size", default="40Gi")
    parser.add_argument("--minio-size", default="32Gi")
    parser.add_argument("--kafka-size", default="16Gi")
    parser.add_argument("--clickhouse-size", default="24Gi")
    parser.add_argument("--runner-memory", default="8Gi")
    parser.add_argument("--require-distinct-nodes", action="store_true")
    args = parser.parse_args()
    print(json.dumps(render(**vars(args)), indent=2))


if __name__ == "__main__":
    main()
