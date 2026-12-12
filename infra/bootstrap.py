import json
import sys
import time
from pathlib import Path
from urllib.request import Request, urlopen

from kafka import KafkaAdminClient
from kafka.admin import ConfigResource, ConfigResourceType, NewTopic

CONSUL = "http://consul:8500/v1"
REGISTRY = "http://registry:8081"
SERVICES = {
    "orders-db": 5432, "inventory-db": 5432, "payment-db": 5432,
    "mongo": 27017, "kafka": 9092, "registry": 8081, "keycloak": 8080,
    "traefik": 8080, "collector": 4317, "tempo": 3200,
    "prometheus": 9090, "grafana": 3000,
}
CHECKS = {
    "registry": "8081/subjects", "keycloak": "9000/health/ready",
    "traefik": "8082/ping", "collector": "13133/", "tempo": "3200/ready",
    "prometheus": "9090/-/ready", "grafana": "3000/api/health",
}
DEFAULTS = {
    "order-service": {
        "payment": {"failureRateThreshold": 50, "slowCallDurationThresholdMs": 1500,
                    "window": 10, "minimumCalls": 5, "coreThreads": 4, "maxThreads": 8,
                    "queueCapacity": 16, "timeLimitMs": 2000, "retryAttempts": 2, "jitter": 0.5},
        "saga": {"pendingMs": 5000, "inventoryReservedMs": 2000, "paymentPendingMs": 6000,
                 "paymentCompletedMs": 1000, "compensatingMs": 3000, "recoveryMs": 500,
                 "backoffMs": 250, "maxAttempts": 4},
    },
    "inventory-service": {"inventory.latencyMs": 0},
    "payment-service": {"payment.forceFail": 0, "payment.latencyMs": 0},
    "order-read-service": {"feedRetentionHours": 24},
    "web-bff": {"chaos.enabled": False, "permitsPerDownstream": 16, "timeoutMs": 250},
    "catalog": {"version": 1, "currency": "USD", "pricesMinor": {"SKU-1": 1200}},
}
SOURCES = {
    "order.events": (-1, ["read", "payment"]),
    "inventory.commands": (7, ["inventory"]),
    "inventory.events": (7, ["order"]),
    "payment.events": (7, ["order"]),
    "chaos.events": (90, ["read"]),
}


def api(url, body=None, method="PUT"):
    req = Request(url) if body is None else Request(
        url, json.dumps(body).encode(), {"Content-Type": "application/json"}, method=method)
    with urlopen(req, timeout=5) as response:
        return json.loads(response.read() or b"null")


def seed_consul():
    for name, port in SERVICES.items():
        probe = ({"HTTP": f"http://{name}:{CHECKS[name]}"} if name in CHECKS
                 else {"TCP": f"{name}:{port}"})
        tags = ["traefik.enable=true",
                "traefik.http.routers.identity.rule=PathPrefix(`/realms/`) || PathPrefix(`/resources/`)"]
        api(f"{CONSUL}/agent/service/register?replace-existing-checks=true", {
            "Name": name, "Address": name, "Port": port,
            "Tags": tags if name == "keycloak" else [],
            "Check": {**probe, "Interval": "5s", "Timeout": "3s"},
        })
    for name, value in DEFAULTS.items():
        api(f"{CONSUL}/kv/config/{name}/data?cas=0", value)


def topics(admin, seed):
    days = {topic: d for topic, (d, _) in SOURCES.items()}
    for topic, (_, groups) in SOURCES.items():
        for group in groups:
            for suffix in ("retry.1", "retry.2", "retry.3", "dlq"):
                days[f"{topic}.{group}.{suffix}"] = 30 if suffix == "dlq" else 7
    retention = {t: str(max(-1, d * 86400000)) for t, d in days.items()}
    missing = set(days) - set(admin.list_topics())
    if seed and missing:
        admin.create_topics([NewTopic(t, 6, 1, topic_configs={
            "retention.ms": retention[t], "cleanup.policy": "delete"}) for t in missing])
    metadata = admin.describe_topics(list(days))
    for topic in metadata:
        if topic["error_code"] or len(topic["partitions"]) != 6:
            raise RuntimeError(topic["topic"])
    resources = [ConfigResource(ConfigResourceType.TOPIC, t) for t in days]
    for response in admin.describe_configs(resources):
        for error, message, _, name, configs in response.resources:
            values = {item[0]: item[1] for item in configs}
            if error or values.get("retention.ms") != retention[name] or values.get("cleanup.policy") != "delete":
                raise RuntimeError((name, message, "invalid topic config"))
    print(f"{len(days)} topics verified")


def schemas(seed):
    schema = {"schemaType": "PROTOBUF", "schema": Path("/envelope.proto").read_text()}
    for topic in SOURCES:
        subject = topic + "-value"
        config = f"{REGISTRY}/config/{subject}"
        versions = f"{REGISTRY}/subjects/{subject}/versions"
        if seed:
            api(config, {"compatibility": "BACKWARD"})
            api(versions, schema, "POST")
        if api(config)["compatibilityLevel"] != "BACKWARD":
            raise RuntimeError(subject)
        if api(versions + "/latest")["schemaType"] != "PROTOBUF":
            raise RuntimeError(subject)
    print("5 Protobuf subjects BACKWARD")


def verify():
    for name in DEFAULTS:
        api(f"{CONSUL}/kv/config/{name}/data?raw")
    for _ in range(36):
        catalog = set(api(CONSUL + "/catalog/services"))
        pending = []
        for name in sorted(catalog | SERVICES.keys() | {"order-service"}):
            entries = api(f"{CONSUL}/health/service/{name}")
            if not entries or any(c["Status"] != "passing" for e in entries for c in e["Checks"]):
                pending.append(name)
        if not pending:
            break
        time.sleep(2)
    if pending:
        raise RuntimeError(f"Unhealthy services: {pending}")
    for name in sorted(catalog):
        print(name, "passing")
    doc = api("http://traefik:8080/realms/fulfil/.well-known/openid-configuration")
    if doc["issuer"] != "http://localhost:8080/realms/fulfil":
        raise RuntimeError(doc["issuer"])
    print("Fulfil OIDC discovery passing")


if __name__ == "__main__":
    seed = sys.argv[1:] != ["verify"]
    admin = KafkaAdminClient(bootstrap_servers="kafka:9092", request_timeout_ms=15000)
    try:
        topics(admin, seed)
    finally:
        admin.close()
    schemas(seed)
    if seed:
        seed_consul()
        Path("/tmp/seeded").touch()
    else:
        verify()
