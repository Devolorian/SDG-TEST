"""The generator: clear errors for bad metadata, and behaviour that changes with the metadata alone."""
import ast
import re
import shutil
from pathlib import Path

import pytest
import yaml

from names import DATABASE, META, PIPELINE as PIPE, RAW, SCHEMAS
from sdg_meta.cli import main
from sdg_meta.loader import MetadataError, load
from sdg_meta.render import HAND_WRITTEN, differences, render

ROOT = Path(__file__).resolve().parents[1]
DAG = f"generated/dags/{PIPE}.py"


@pytest.fixture
def project(tmp_path):
    shutil.copytree(ROOT / "metadata", tmp_path / "metadata")
    return tmp_path


def edit(project, file, old, new):
    path = project / "metadata" / file
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new, 1), encoding="utf-8")


def build(project, env="dev"):
    files = render(load(project), env)
    for path, text in files.items():
        if path.endswith(".py"):
            ast.parse(text)
    return files


def test_committed_files_are_up_to_date():
    assert differences(ROOT, build(ROOT)) == ([], [])


@pytest.mark.parametrize("file, old, new, expected", [
    ("entities/customer.yml", "type: full_snapshot", "type: full_snapshoot", "customer.yml:6: load.type: 'full_snapshoot' is not allowed. Did you mean 'full_snapshot'?"),
    ("entities/customer.yml", "primary_key:", "primary_keys:", "primary_keys: unknown setting. Did you mean 'primary_key'?"),
    ("entities/customer.yml", "target: {table: CUSTOMER}\n", "", "required setting 'target' is missing"),
    ("entities/customer.yml", '"decimal(15,2)"', "money", "customer.yml:13: columns[5].type: 'money' is not valid; expected one of string, integer"),
    ("entities/customer.yml", "[c_custkey]", "[c_custky]", "column 'c_custky' is not in 'columns'. Did you mean 'c_custkey'?"),
    ("entities/customer.yml", "references: nation", "references: nations", "entity 'nations' does not exist. Did you mean 'nation'?"),
    ("entities/customer.yml", f"pipeline: {PIPE}", f"pipeline: {PIPE}s", f"Did you mean '{PIPE}'?"),
    ("entities/customer.yml", "format: csv_utf8", "format: csv", "format 'csv' is not in platform.yml"),
    ("entities/customer.yml", "{period}/customer.csv", "customer.csv", "expected a relative path that contains {period}"),
    ("entities/customer.yml", "description:", "entity: customer\ndescription:", "customer.yml:2: not valid YAML: key 'entity' is repeated"),
    ("entities/customer.yml", "columns:", "columns: [", "customer.yml"),
    ("entities/customer.yml", "entity: customer", "entity: client", "must match the file name"),
    ("entities/customer.yml", "table: CUSTOMER", "table: NATION", "table 'TPCH.NATION' is already used by"),
    ("entities/customer.yml", "{name: c_nationkey, type: integer}", "{name: c_nationkey, type: string}", "would get a different hash"),
    ("entities/customer.yml", "{hub: customer}", "{hub: client}", "hub 'client' is not in this file's 'vault.hubs'"),
    ("entities/customer.yml", "    customer_personal: {hub: customer, personal: true}\n", "", "column 'c_phone' is personal, but no satellite with 'personal: true' holds it"),
    ("entities/customer.yml", "{hub: customer}", "{hub: customer, columns: [c_phone]}", "column 'c_phone' is personal and needs a satellite with 'personal: true'"),
    ("entities/customer.yml", "personal: true}\nchecks", "personal: true, columns: [c_name, c_acctbal]}\nchecks", "column 'c_acctbal' is not marked 'personal: true'"),
    ("entities/customer.yml", "{name: c_custkey, type: integer}", "{name: c_custkey, type: integer, personal: true}", "key column 'c_custkey' cannot be personal"),
    ("entities/nation.yml", "description:", "enabled: false\ndescription:", "entity 'nation' is disabled"),
    ("entities/region.yml", "vault:", "depends_on: [lineitem]\nvault:", "in a circle"),
    ("entities/orders.yml", "references: customer}", "references: customer, expression: 1=1}", "set either 'foreign_key'"),
    ("entities/orders.yml", "references: customer}", "references: customer}\n  - {name: x, expression: 1=1, every_parent: true}", "'every_parent' is only used with 'foreign_key'"),
    ("platform.yml", f"raw: {META.platform['schemas']['raw']}", "raw: raw data", "platform.yml"),
    ("platform.yml", f"raw: {META.platform['schemas']['raw']}", "raw: RAW", "platform.yml"),
    ("entities/customer.yml", "system: TPCH", "system: TPHC", "'TPHC' is not in metadata/sources.yml. Did you mean 'TPCH'?"),
    ("sources.yml", "key: TPC,", "key: TPCH,", "sources.yml:5: sources.TPCH.key: 'TPCH' is not valid; expected three capital letters"),
    ("sources.yml", "  TPCH:", "  CRM: {key: TPC, description: x}\n  TPCH:", "key 'TPC' is already used by CRM"),
    ("entities/lineitem.yml", "line_number: l_linenumber", "source_key: l_linenumber", "'source_key' is reserved"),
    ("platform.yml", f"raw_vault: {SCHEMAS['raw_vault']}", f"raw_vault: {SCHEMAS['raw']}", f"raw schema '{SCHEMAS['raw']}' is already the raw_vault schema"),
])
def test_bad_metadata_stops_the_build(project, capsys, file, old, new, expected):
    edit(project, file, old, new)
    assert main(["build", "--root", str(project)]) == 1
    err = capsys.readouterr().err
    assert expected in err and "Nothing was generated" in err and "Traceback" not in err
    assert not (project / "generated").exists()


def test_all_problems_are_listed_at_once(project):
    edit(project, "entities/customer.yml", "[c_custkey]", "[nope]")
    edit(project, "entities/part.yml", "[p_partkey]", "[nope]")
    with pytest.raises(MetadataError) as err:
        load(project)
    assert {p.split(":")[0] for p in err.value.problems} == {"metadata/entities/customer.yml", "metadata/entities/part.yml"}


def test_new_entity_needs_only_a_yaml_file(project):
    before = build(project)
    (project / "metadata/entities/promo.yml").write_text("""
entity: promo
description: Promotions
pipeline: PIPE
source: {system: TPCH, path: "{period}/promo.csv", format: csv_utf8}
target: {table: PROMO}
load: {type: incremental}
columns:
  - {name: promo_id, type: integer}
  - {name: partkey, type: integer}
  - {name: starts_at, type: timestamp}
primary_key: [promo_id]
vault:
  hubs: {promo: [promo_id], part: [partkey]}
  links: {promo_part: {hubs: [promo, part]}}
  satellites: {promo: {hub: promo}}
checks:
  - {name: part_exists, foreign_key: [partkey], references: part}
""".replace("PIPE", PIPE))
    after = build(project)
    assert "load_part >> checks_promo" in after[DAG] and "ingest_promo" not in before[DAG]
    assert '"stg_promo"' in after["dbt/models/generated/raw_vault/hub_part.sql"]
    assert "dbt/models/generated/raw_vault/link_promo_part.sql" in after


def test_second_source_may_use_the_same_table_name(project):
    edit(project, "sources.yml", "  TPCH:", "  CRM: {key: CRM, description: Customer relations}\n  TPCH:")
    text = (project / "metadata/entities/customer.yml").read_text()
    crm = (text.replace("entity: customer", "entity: crm_customer").replace("system: TPCH", "system: CRM")
           .replace(f"pipeline: {PIPE}", "pipeline: crm_load").replace("{period}/customer.csv", "crm/{period}/customer.csv")
           .replace("    customer: {hub: customer}", "    customer_crm: {hub: customer}")
           .replace("customer_personal:", "customer_crm_personal:").split("checks:")[0])
    (project / "metadata/entities/crm_customer.yml").write_text(crm)
    pipe = (project / f"metadata/pipelines/{PIPE}.yml").read_text()
    (project / "metadata/pipelines/crm_load.yml").write_text(pipe.replace(PIPE, "crm_load", 1).replace("{period}_sample", "{period}_crm"))
    files = build(project)
    crm_schema = META.platform["schemas"]["raw"].replace("{source}", "CRM")
    own, other = files["generated/sql/crm_load/crm_customer/load.sql"], files[f"generated/sql/{PIPE}/customer/load.sql"]
    assert f"COPY INTO {DATABASE}.{crm_schema}.CUSTOMER" in own and f"@{DATABASE}.{crm_schema}.LANDING/" in own and SCHEMAS["raw"] not in own
    assert f"COPY INTO {RAW}.CUSTOMER" in other and crm_schema not in other
    assert f"CREATE SCHEMA IF NOT EXISTS {DATABASE}.{crm_schema};" in files["generated/sql/crm_load/setup.sql"]
    assert "source('raw_crm', 'CUSTOMER')" in files["dbt/models/generated/staging/base_crm_customer.sql"]
    sources = yaml.safe_load(files["dbt/models/generated/staging/_sources.yml"])["sources"]
    assert [(s["schema"], len(s["tables"])) for s in sources] == [(crm_schema, 1), (SCHEMAS["raw"], 8), (SCHEMAS["control"], 1)]
    # Both feed one hub, and the source key keeps customer 1 of each system apart.
    hub = files["dbt/models/generated/raw_vault/hub_customer.sql"]
    assert 'src_nk=["SOURCE_KEY", "CUSTOMER_KEY"]' in hub and '"stg_crm_customer"' in hub and '"stg_customer"' in hub
    for entity, key in (("crm_customer", "CRM"), ("customer", "TPC")):
        assert f"'{key}' AS SOURCE_KEY" in files[f"dbt/models/generated/staging/base_{entity}.sql"]
        stage = files[f"dbt/models/generated/staging/stg_{entity}.sql"]
        assert "\"HK_CUSTOMER\": ['SOURCE_KEY', 'CUSTOMER_KEY']" in stage
        assert "\"LK_CUSTOMER_NATION\": ['SOURCE_KEY', 'CUSTOMER_KEY', 'NATION_KEY']" in stage
    ref = files["dbt/models/generated/raw_vault/ref_source.sql"]
    assert re.findall(r"'(\w{3})' AS SOURCE_KEY", ref) == ["CRM", "TPC"] and f"tags=['crm_load', '{PIPE}', 'ref']" in ref
    # The vault still shares one namespace: the build refuses a repeated satellite name instead of mixing two sources.
    (project / "metadata/entities/crm_customer.yml").write_text(crm.replace("customer_crm: {hub", "customer: {hub"))
    with pytest.raises(MetadataError, match="satellite 'customer' is already defined"):
        load(project)


def test_metadata_changes_reach_every_layer(project):
    edit(project, "entities/customer.yml", "vault:", "execution: {retries: 5}\ndepends_on: [region]\nvault:")
    edit(project, "entities/customer.yml", "  - {name: c_comment", "  - {name: c_email, type: string}\n  - {name: c_comment")
    files = build(project)
    assert 'default_args={"retries": 5}' in files[DAG] and "gate_region >> load_customer" in files[DAG]
    assert "ADD COLUMN IF NOT EXISTS C_EMAIL" in files[f"generated/sql/{PIPE}/customer/load.sql"]
    assert '"C_EMAIL"' in files["dbt/models/generated/raw_vault/sat_customer.sql"]


def test_personal_columns_stay_in_the_schema_for_personal_data(project):
    edit(project, "entities/customer.yml", "{name: c_mktsegment, type: string}", "{name: c_mktsegment, type: string, personal: true}")
    files = build(project)
    vault = {Path(p).stem: text for p, text in files.items() if p.startswith("dbt/models/generated/raw_vault/") and p.endswith(".sql")}
    assert [name for name, text in vault.items() if "C_MKTSEGMENT" in text] == ["sat_customer_personal"]
    assert f"schema='{SCHEMAS['personal']}'" in vault["sat_customer_personal"] and f"schema='{SCHEMAS['raw_vault']}'" in vault["sat_customer"]
    assert f"COMMENT ON COLUMN {RAW}.CUSTOMER.C_MKTSEGMENT IS 'Personal data'" in files[f"generated/sql/{PIPE}/customer/load.sql"]


def test_models_outside_that_schema_do_not_read_personal_data():
    readable = [p for d in ("mart", "business_vault") for p in (ROOT / "dbt/models" / d).glob("*.sql")]
    columns = [c["name"].upper() for c in load(ROOT).entities["customer"]["columns"] if c.get("personal")]
    assert readable and columns
    assert not [p.name for p in readable for word in ["customer_personal'", *columns] if word in p.read_text(encoding="utf-8")]


def test_only_staging_tables_are_transient():
    settings = yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text(encoding="utf-8"))
    assert settings["models"]["sdg_data_vault"]["+transient"] is False
    models = {p.stem: p.read_text(encoding="utf-8") for p in (ROOT / "dbt/models").rglob("*.sql")}
    assert {name for name, text in models.items() if "transient=" in text} == {name for name in models if name.startswith("stg_")}


def test_disabled_entity_disappears_and_old_files_are_removed(project):
    assert main(["build", "--root", str(project)]) == 0
    edit(project, "entities/lineitem.yml", "description:", "enabled: false\ndescription:")
    assert main(["check", "--root", str(project)]) == 1
    assert main(["build", "--root", str(project)]) == 0
    assert not (project / "dbt/models/generated/raw_vault/sat_order_line.sql").exists()
    assert "lineitem" not in (project / DAG).read_text()
    assert main(["check", "--root", str(project)]) == 0


def test_environment_schedule_and_cloud_landing_come_from_metadata(project):
    edit(project, f"pipelines/{PIPE}.yml", "schedule: null", 'schedule: "0 6 3 * *"')
    files = build(project, "prod")
    text = "\n".join(files.values())
    assert f"SDG_PROD.{SCHEMAS['raw']}.CUSTOMER" in text and DATABASE not in text and "SDG_MCP" not in text
    assert "logical_date.subtract(months=1)" in files[DAG] and "unpack_archive" not in files[DAG]
    assert f"generated/sql/{PIPE}/customer/upload.sql" not in files and "upload_customer" not in files[DAG]
    setup = files[f"generated/sql/{PIPE}/setup.sql"]
    assert "STORAGE_INTEGRATION = SDG_S3_LANDING" in setup and "s3://sdg-landing-prod/tpch/" in setup
    assert "/opt/airflow/landing" not in text
    dev = build(project, "dev")  # the same metadata still serves the local folder
    assert "unpack_archive" in dev[DAG] and f"generated/sql/{PIPE}/customer/upload.sql" in dev and "s3://" not in "".join(dev.values())


def test_every_table_and_model_has_a_comment():
    files = render(load(ROOT), "dev")
    sql = "\n".join(text for path, text in files.items() if path.endswith(".sql"))
    tables = set(re.findall(r"CREATE TABLE IF NOT EXISTS (\S+)", sql))
    assert tables and tables == set(re.findall(r"COMMENT ON TABLE (\S+) IS '[^']", sql))
    described = {m["name"] for path, text in files.items() if path.endswith("_models.yml") for m in yaml.safe_load(text)["models"] if m["description"]}
    assert described == {Path(path).stem for path in files if path.startswith("dbt/models/") and path.endswith(".sql")}


def test_renaming_schemas_and_the_pipeline_needs_only_the_metadata(project):
    names, new = {*SCHEMAS.values(), PIPE}, f"new_{PIPE}"
    platform = project / "metadata/platform.yml"
    text = platform.read_text(encoding="utf-8")
    for key, name in META.platform["schemas"].items():
        text = text.replace(f"  {key}: {name}", f"  {key}: NEW_{name}")
    platform.write_text(text, encoding="utf-8")
    pipeline = project / f"metadata/pipelines/{PIPE}.yml"
    pipeline.with_name(f"{new}.yml").write_text(pipeline.read_text(encoding="utf-8").replace(f"pipeline: {PIPE}", f"pipeline: {new}"), encoding="utf-8")
    pipeline.unlink()
    for path in (project / "metadata/entities").glob("*.yml"):
        path.write_text(path.read_text(encoding="utf-8").replace(f"pipeline: {PIPE}", f"pipeline: {new}"), encoding="utf-8")
    files = build(project)
    folders = yaml.safe_load(files["dbt/dbt_project.yml"])["models"]["sdg_data_vault"]
    assert {f: (folders[f]["+schema"], folders[f]["+tags"]) for f in ("business_vault", "mart", "personal")} == {
        f: ("NEW_" + SCHEMAS[f], [new, f]) for f in ("business_vault", "mart", "personal")}
    # Neither the generated files nor the hand-written dbt files may still hold an old name.
    for d in ("models", "macros", "tests"):
        files |= {str(p.relative_to(ROOT)): p.read_text(encoding="utf-8") for p in (ROOT / "dbt" / d).rglob("*.*") if "generated" not in p.parts}
    old = re.compile(rf"\b({'|'.join(map(re.escape, names))})\b")
    assert {path: found for path, body in files.items() if (found := sorted(set(old.findall(body))))} == {}


def test_every_folder_with_hand_written_models_has_a_schema_and_a_pipeline():
    folders = {p.name for p in (ROOT / "dbt/models").iterdir() if p.is_dir()} - {"generated"}
    assert folders == set(HAND_WRITTEN)
    assert folders == {f for p in META.pipelines.values() for f in p["dbt_folders"]}
