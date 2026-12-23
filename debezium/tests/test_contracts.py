"""
"Contract" tests for the Debezium configuration.

The CDC configuration is spread over several files that must agree with each other: the
connector (JSON), the Postgres SQL (publication, heartbeat, permissions), the compose file
(environment variables, sink topic) and the scripts. A typo in a single one breaks the
pipeline at runtime; these tests catch it without starting anything.

    python3 -m unittest discover -s debezium/tests -v
"""

import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONNECTOR = json.loads((ROOT / "debezium/postgres-connector.json").read_text())
INITDB = ROOT / "postgres/initdb"
SQL = "\n".join(p.read_text() for p in sorted(INITDB.glob("*.sql")))
REGISTER = (ROOT / "debezium/register.sh").read_text()
RESYNC = (ROOT / "debezium/resync.sh").read_text()


def compose_config() -> dict:
    """The compose file as resolved by Docker (no PyYAML needed)."""
    out = subprocess.run(
        ["docker", "compose", "config", "--format", "json"],
        cwd=ROOT, check=True, capture_output=True, text=True,
    )
    return json.loads(out.stdout)


def publication_tables(name: str) -> set[str]:
    m = re.search(rf"CREATE PUBLICATION\s+{name}\s+FOR TABLE\s+([^;]+);", SQL, re.I)
    assert m, f"CREATE PUBLICATION {name} not found in postgres/initdb"
    return {t.strip().removeprefix("public.") for t in m.group(1).split(",")}


def script_var(script: str, var: str) -> str:
    m = re.search(rf"^{var}=(?:\$\{{\w+:-)?([\w.-]+)", script, re.M)
    assert m, f"{var} not found"
    return m.group(1)


class ConnectorTest(unittest.TestCase):
    def test_plugin_and_connector(self):
        self.assertEqual(CONNECTOR["connector.class"], "io.debezium.connector.postgresql.PostgresConnector")
        # The default is decoderbufs, which does not ship with Postgres: pgoutput is the built-in one
        self.assertEqual(CONNECTOR["plugin.name"], "pgoutput")

    def test_uses_the_debezium_role_not_a_superuser(self):
        self.assertEqual(CONNECTOR["database.user"], "debezium")
        self.assertRegex(SQL + (INITDB / "01-roles.sh").read_text(), r"CREATE ROLE debezium\s+LOGIN REPLICATION")

    def test_password_is_not_in_plain_text(self):
        self.assertRegex(CONNECTOR["database.password"], r"^\$\{env:\w+\}$")

    def test_publication_created_in_sql_not_autocreated(self):
        self.assertEqual(CONNECTOR["publication.autocreate.mode"], "disabled")
        tables = publication_tables(CONNECTOR["publication.name"])
        for t in CONNECTOR["table.include.list"].split(","):
            self.assertIn(t.strip().removeprefix("public."), tables)

    def test_heartbeat_writes_to_a_published_table_with_grants(self):
        self.assertGreater(int(CONNECTOR["heartbeat.interval.ms"]), 0)
        m = re.search(r"INSERT INTO\s+(?:public\.)?(\w+)", CONNECTOR["heartbeat.action.query"], re.I)
        table = m.group(1)
        self.assertIn(table, publication_tables(CONNECTOR["publication.name"]),
                      "the heartbeat table must be in the publication or the slot does not advance")
        self.assertRegex(SQL, rf"GRANT[^;]*INSERT[^;]*UPDATE[^;]*ON {table} TO debezium")
        # The heartbeat table must not produce events in Kafka
        self.assertNotIn(table, CONNECTOR["table.include.list"])

    def test_captured_tables_have_replica_identity_full(self):
        for t in CONNECTOR["table.include.list"].split(","):
            name = t.strip().removeprefix("public.")
            self.assertRegex(SQL, rf"ALTER TABLE {name} REPLICA IDENTITY FULL")

    def test_schemaless_json_for_key_and_value(self):
        for side in ("key", "value"):
            self.assertEqual(CONNECTOR[f"{side}.converter"], "org.apache.kafka.connect.json.JsonConverter")
            self.assertEqual(CONNECTOR[f"{side}.converter.schemas.enable"], "false")

    def test_numeric_arrives_as_a_number(self):
        # "precise" (the default) sends NUMERIC as base64-encoded bytes
        self.assertEqual(CONNECTOR["decimal.handling.mode"], "double")


class ScriptsTest(unittest.TestCase):
    def test_register_and_resync_use_the_same_connector(self):
        self.assertEqual(script_var(REGISTER, "NAME"), script_var(RESYNC, "NAME"))

    def test_resync_uses_the_connector_slot(self):
        self.assertEqual(script_var(RESYNC, "SLOT"), CONNECTOR["slot.name"])

    def test_resync_uses_the_connector_topic(self):
        expected = f'{CONNECTOR["topic.prefix"]}.{CONNECTOR["table.include.list"]}'
        self.assertEqual(script_var(RESYNC, "TOPIC"), expected)

    def test_register_fails_if_the_connector_fails(self):
        self.assertIn('"state":"FAILED"', REGISTER)
        self.assertIn("exit 1", REGISTER)


@unittest.skipUnless(shutil.which("docker"), "needs the docker CLI to resolve the compose file")
class ComposeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.services = compose_config()["services"]

    def test_image_from_quay(self):
        self.assertRegex(self.services["connect"]["image"], r"^quay\.io/debezium/connect:\d+\.\d+\.\d+\.Final$")

    def test_password_variable_exists_in_connect(self):
        env = self.services["connect"]["environment"]
        var = re.fullmatch(r"\$\{env:(\w+)\}", CONNECTOR["database.password"]).group(1)
        self.assertIn(var, env)
        self.assertEqual(env["CONNECT_CONFIG_PROVIDERS"], "env")
        self.assertTrue(env["CONNECT_CONFIG_PROVIDERS_ENV_CLASS"].endswith("EnvVarConfigProvider"))

    def test_connect_password_matches_postgres(self):
        pg = self.services["postgres"]["environment"]
        self.assertEqual(self.services["connect"]["environment"]["DEBEZIUM_DB_PASSWORD"], pg["DEBEZIUM_DB_PASSWORD"])

    def test_sink_reads_the_topic_debezium_produces(self):
        expected = f'{CONNECTOR["topic.prefix"]}.{CONNECTOR["table.include.list"]}'
        self.assertEqual(self.services["es-sink"]["environment"]["KAFKA_TOPIC"], expected)

    def test_hostname_and_database(self):
        self.assertIn(CONNECTOR["database.hostname"], self.services)
        self.assertEqual(self.services["postgres"]["environment"]["POSTGRES_DB"], CONNECTOR["database.dbname"])

    def test_connect_init_mounts_the_json_it_registers(self):
        mounts = {v["target"]: v["source"] for v in self.services["connect-init"]["volumes"]}
        self.assertTrue(mounts["/debezium"].endswith("/debezium"))
        self.assertIn("/debezium/postgres-connector.json", REGISTER)


if __name__ == "__main__":
    unittest.main()
