"""
Kafka "contract" tests: the topics created by kafka/create-topics.sh must be the ones
Debezium produces to and the sink consumes, with the configuration the pipeline needs.
Nothing is started (the compose file is resolved with `docker compose config`).

    python3 -m unittest discover -s kafka/tests -v
"""

import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = (ROOT / "kafka/create-topics.sh").read_text()
CONNECTOR = json.loads((ROOT / "debezium/postgres-connector.json").read_text())
RESYNC = (ROOT / "debezium/resync.sh").read_text()


def created_topics() -> dict[str, dict]:
    """{topic: {"partitions": n, "config": {key: value}}} as defined in create-topics.sh."""
    topics = {}
    for name, partitions, config in re.findall(r'^topic (\S+) (\d+) \\\n\s+"([^"]+)"', SCRIPT, re.M):
        topics[name] = {
            "partitions": int(partitions),
            "config": dict(kv.split("=", 1) for kv in config.split(",")),
        }
    return topics


TOPICS = created_topics()
DATA_TOPIC = f'{CONNECTOR["topic.prefix"]}.{CONNECTOR["table.include.list"]}'
HEARTBEAT_TOPIC = f'{CONNECTOR.get("topic.heartbeat.prefix", "__debezium-heartbeat")}.{CONNECTOR["topic.prefix"]}'


class TopicsTest(unittest.TestCase):
    def test_script_defines_topics(self):
        self.assertGreaterEqual(len(TOPICS), 2, "the parser found no topics in the script")

    def test_debezium_data_topic_exists(self):
        self.assertIn(DATA_TOPIC, TOPICS)

    def test_heartbeat_topic_exists(self):
        # With auto-create disabled, Debezium could not publish heartbeats if it were missing
        self.assertIn(HEARTBEAT_TOPIC, TOPICS)

    def test_data_topic_is_compacted_with_one_partition(self):
        t = TOPICS[DATA_TOPIC]
        self.assertEqual(t["config"]["cleanup.policy"], "compact")
        self.assertEqual(t["partitions"], 1)
        self.assertIn("delete.retention.ms", t["config"])

    def test_compaction_requires_tombstones(self):
        # Without a tombstone, the last event of a deleted row (op = d) would be kept forever
        if TOPICS[DATA_TOPIC]["config"]["cleanup.policy"] == "compact":
            self.assertEqual(CONNECTOR["tombstones.on.delete"], "true")

    def test_dlq_exists_and_is_not_compacted(self):
        dlq = TOPICS[f"{DATA_TOPIC}.dlq"]
        self.assertEqual(dlq["config"]["cleanup.policy"], "delete")

    def test_resync_uses_an_existing_topic(self):
        resync_topic = re.search(r"^TOPIC=(\S+)", RESYNC, re.M).group(1)
        self.assertIn(resync_topic, TOPICS)


@unittest.skipUnless(shutil.which("docker"), "needs the docker CLI to resolve the compose file")
class ComposeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        out = subprocess.run(["docker", "compose", "config", "--format", "json"],
                             cwd=ROOT, check=True, capture_output=True, text=True)
        cls.config = json.loads(out.stdout)
        cls.services = cls.config["services"]
        cls.kafka_env = cls.services["kafka"]["environment"]

    def test_auto_create_disabled(self):
        self.assertEqual(self.kafka_env["KAFKA_AUTO_CREATE_TOPICS_ENABLE"], "false")

    def test_sink_consumes_a_created_topic(self):
        self.assertIn(self.services["es-sink"]["environment"]["KAFKA_TOPIC"], TOPICS)

    def test_sink_writes_to_a_created_dlq(self):
        env = self.services["es-sink"]["environment"]
        self.assertIn(env.get("DLQ_TOPIC", env["KAFKA_TOPIC"] + ".dlq"), TOPICS)

    def test_kafka_init_uses_the_broker_image(self):
        self.assertEqual(self.services["kafka-init"]["image"], self.services["kafka"]["image"])

    def test_producer_and_consumer_wait_for_topics(self):
        for svc in ("connect", "es-sink"):
            dep = self.services[svc]["depends_on"].get("kafka-init", {})
            self.assertEqual(dep.get("condition"), "service_completed_successfully", svc)

    def test_persistent_data_with_fixed_cluster_id(self):
        log_dir = self.kafka_env["KAFKA_LOG_DIRS"]
        mounts = {v["target"]: v for v in self.services["kafka"]["volumes"]}
        self.assertEqual(mounts[log_dir]["type"], "volume")
        self.assertRegex(self.kafka_env["CLUSTER_ID"], r"^[A-Za-z0-9_-]{22}$")

    def test_heap_is_limited(self):
        self.assertIn("-Xmx", self.kafka_env["KAFKA_HEAP_OPTS"])
        self.assertIn("-Xmx", self.services["connect"]["environment"]["HEAP_OPTS"])


if __name__ == "__main__":
    unittest.main()
