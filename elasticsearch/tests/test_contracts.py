"""
Elasticsearch "contract" tests: the template mapping must cover exactly the Postgres
columns and the metadata the sink writes (with `dynamic: strict`, any mismatch sends events
to the DLQ). Nothing is started.

    python3 -m unittest discover -s elasticsearch/tests -v
"""

import json
import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = json.loads((ROOT / "elasticsearch/products-template.json").read_text())
MAPPING = TEMPLATE["template"]["mappings"]
SCHEMA_SQL = (ROOT / "postgres/initdb/02-schema.sql").read_text()
SINK_BULK = (ROOT / "sink/src/bulk.rs").read_text()
SINK_ES = (ROOT / "sink/src/es.rs").read_text()
INIT = (ROOT / "elasticsearch/init.sh").read_text()


def postgres_columns(table: str) -> set[str]:
    body = re.search(rf"CREATE TABLE {table} \((.*?)\n\);", SCHEMA_SQL, re.S).group(1)
    cols = set()
    for line in body.splitlines():
        line = line.strip()
        if line and not line.startswith(("--", "CONSTRAINT")):
            cols.add(line.split()[0])
    return cols


class MappingTest(unittest.TestCase):
    def test_strict_mapping(self):
        self.assertEqual(MAPPING["dynamic"], "strict")

    def test_mapping_covers_the_postgres_columns(self):
        mapped = set(MAPPING["properties"]) - {"_cdc"}
        self.assertEqual(mapped, postgres_columns("products"),
                         "a Postgres column with no ES field (or vice versa): events would go to the DLQ")

    def test_mapping_covers_the_metadata_the_sink_writes(self):
        block = re.search(r'"_cdc".*?json!\(\{(.*?)\}\)', SINK_BULK, re.S).group(1)
        written = set(re.findall(r'"(\w+)":', block))
        self.assertEqual(set(MAPPING["properties"]["_cdc"]["properties"]), written)

    def test_name_supports_search_as_you_type(self):
        name = MAPPING["properties"]["name"]
        self.assertEqual(name["type"], "search_as_you_type")
        self.assertIn("keyword", name["fields"])

    def test_analyzer_folds_accents_and_stems_english(self):
        analyzer = TEMPLATE["template"]["settings"]["analysis"]["analyzer"]["en_text"]
        self.assertIn("asciifolding", analyzer["filter"])
        self.assertIn("light_english_stemmer", analyzer["filter"])
        for field in ("name", "description"):
            self.assertEqual(MAPPING["properties"][field]["analyzer"], "en_text", field)

    def test_single_node_without_replicas(self):
        self.assertEqual(TEMPLATE["template"]["settings"]["number_of_replicas"], 0)


class OwnershipTest(unittest.TestCase):
    def test_template_covers_the_versioned_indices(self):
        self.assertIn("products-*", TEMPLATE["index_patterns"])
        self.assertIn("${ALIAS}-v1", INIT)

    def test_sink_neither_defines_mapping_nor_creates_indices(self):
        # A single source of truth: elasticsearch/products-template.json
        self.assertNotIn('"mappings"', SINK_ES)
        self.assertNotRegex(SINK_ES, r"\.put\(")


@unittest.skipUnless(shutil.which("docker"), "needs the docker CLI to resolve the compose file")
class ComposeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        out = subprocess.run(["docker", "compose", "config", "--format", "json"],
                             cwd=ROOT, check=True, capture_output=True, text=True)
        cls.services = json.loads(out.stdout)["services"]

    def test_api_and_sink_use_the_alias(self):
        for svc in ("api", "es-sink"):
            self.assertEqual(self.services[svc]["environment"]["ES_INDEX"], "products", svc)

    def test_api_and_sink_wait_for_es_init(self):
        for svc in ("api", "es-sink"):
            dep = self.services[svc]["depends_on"].get("es-init", {})
            self.assertEqual(dep.get("condition"), "service_completed_successfully", svc)

    def test_es_does_not_create_indices_implicitly(self):
        self.assertEqual(self.services["elasticsearch"]["environment"]["action.auto_create_index"], "false")


if __name__ == "__main__":
    unittest.main()
