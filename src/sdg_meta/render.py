"""Turn checked metadata into files. The result is a plain {path: text} mapping, so it can be compared or written."""
from __future__ import annotations

import json
import pprint
from pathlib import Path

from jinja2 import Environment, PackageLoader, StrictUndefined

from . import snowflake
from .loader import Metadata, dependencies, hub_key_names, raw_schema, satellite_columns

RUN_ID = "{{ run_id }}"
HAND_WRITTEN = ("business_vault", "mart", "personal")  # folders in dbt/models, named like the keys under "schemas" in platform.yml
EXECUTION = ("retries", "retry_delay_minutes", "timeout_minutes")


def _py(value) -> str:
    return pprint.pformat(value, width=100, compact=True, sort_dicts=False)


def _jinja() -> Environment:
    # Square brackets leave the {{ }} of Airflow and dbt untouched in the output.
    env = Environment(
        loader=PackageLoader("sdg_meta"), undefined=StrictUndefined, keep_trailing_newline=True,
        block_start_string="[%", block_end_string="%]", variable_start_string="[[", variable_end_string="]]",
        comment_start_string="[#", comment_end_string="#]", trim_blocks=True, lstrip_blocks=True,
    )
    env.filters.update(
        q=snowflake.quote, cast=snowflake.cast, try_cast=snowflake.try_cast, py=_py,
        prefix=lambda text, before: before + text,
    )
    return env


def period_expression(pipeline: dict) -> str:
    """Airflow template that gives YYYYMM: the run parameter or, on a schedule, the run date plus the offset."""
    if not pipeline["schedule"]:
        return "{{ params.period }}"
    months = -pipeline.get("default_period_offset_months", 0)
    return "{{ params.period or logical_date.subtract(months=%d).strftime('%%Y%%m') }}" % months


def _checks(entity: dict, meta: Metadata) -> list[dict]:
    """Automatic checks for every entity, then the ones listed in its file."""
    def raw_table(e: dict) -> str:
        return f"{meta.env['database']}.{raw_schema(meta.platform, e)}.{e['target']['table']}"

    up = str.upper
    types = {c["name"]: c["type"] for c in entity["columns"]}
    keys = [up(k) for k in entity["primary_key"]]
    required = [up(c["name"]) for c in entity["columns"] if not c.get("nullable")]
    typed = [c for c in entity["columns"] if c["type"] != "string"]
    out = [
        {"name": "file_has_rows", "severity": "error", "sql": "SELECT IFF(COUNT(*) = 0, 1, 0) FROM loaded"},
        {"name": "required_values", "severity": "error",
         "sql": f"SELECT COUNT_IF({' OR '.join(f'{c} IS NULL' for c in required)}) FROM typed"},
        {"name": "primary_key_unique", "severity": "error",
         "sql": f"SELECT COUNT(*) FROM (SELECT {', '.join(keys)} FROM typed GROUP BY {', '.join(keys)} HAVING COUNT(*) > 1)"},
    ]
    if typed:
        bad = " OR ".join(snowflake.is_bad_value(up(c["name"]), c["type"]) for c in typed)
        out.append({"name": "values_match_types", "severity": "error", "sql": f"SELECT COUNT_IF({bad}) FROM loaded"})
    if entity["load"]["type"] == "full_snapshot":
        # A snapshot should still hold every key of the previous one. Deletions are reported, not applied.
        table = raw_table(entity)
        key_sql = ", ".join(f"{snowflake.try_cast(k, types[k.lower()])} AS {k}" for k in keys)
        out.append({"name": "keys_missing_since_previous_period", "severity": "warn", "sql": (
            f"SELECT COUNT(*) FROM (SELECT {key_sql} FROM {table} WHERE _PERIOD = "
            f"(SELECT MAX(_PERIOD) FROM {table} WHERE _PERIOD < '{meta.period}')) p "
            f"LEFT JOIN typed t ON {' AND '.join(f't.{k} = p.{k}' for k in keys)} WHERE t.{keys[0]} IS NULL")})
    for check in entity.get("checks", []):
        if "expression" in check:
            sql = f"SELECT COUNT_IF(NOT ({check['expression'].replace('{period}', meta.period)})) FROM typed"
        elif check.get("every_parent"):
            parent = meta.entities[check["references"]]
            ptypes = {c["name"]: c["type"] for c in parent["columns"]}
            pairs = list(zip(check["foreign_key"], parent["primary_key"]))
            pkeys = ", ".join(f"{snowflake.try_cast(up(p), ptypes[p])} AS {up(p)}" for _, p in pairs)
            sql = (
                f"SELECT COUNT(*) FROM (SELECT DISTINCT {pkeys} FROM {raw_table(parent)} WHERE _PERIOD = '{meta.period}') p "
                f"LEFT JOIN typed c ON {' AND '.join(f'c.{up(c)} = p.{up(p)}' for c, p in pairs)} WHERE c.{up(pairs[0][0])} IS NULL")
        else:
            parent = meta.entities[check["references"]]
            ptypes = {c["name"]: c["type"] for c in parent["columns"]}
            pairs = list(zip(check["foreign_key"], parent["primary_key"]))
            # A snapshot parent is complete in each period; an incremental one is complete only over all periods so far.
            op = "=" if parent["load"]["type"] == "full_snapshot" else "<="
            pkeys = ", ".join(f"{snowflake.try_cast(up(p), ptypes[p])} AS {up(p)}" for _, p in pairs)
            sql = (
                f"SELECT COUNT(*) FROM typed c LEFT JOIN (SELECT DISTINCT {pkeys} FROM {raw_table(parent)} "
                f"WHERE _PERIOD {op} '{meta.period}') p ON {' AND '.join(f'p.{up(p)} = c.{up(c)}' for c, p in pairs)} "
                f"WHERE {' AND '.join(f'c.{up(c)} IS NOT NULL' for c, _ in pairs)} AND p.{up(pairs[0][1])} IS NULL")
        out.append({"name": check["name"], "severity": check.get("severity", "error"), "sql": sql})
    return out


def _staging(entity: dict) -> tuple[dict, dict]:
    """Uniform key columns for the hubs and links, and the hashes AutomateDV should add.

    Every hub and link hash starts with the source key, so equal numbers from two systems do not become one record."""
    vault, columns = entity["vault"], {c["name"]: c for c in entity["columns"]}
    key_columns, hashed = {}, {}
    for hub, cols in vault["hubs"].items():
        names = hub_key_names(hub, cols)
        key_columns.update({n: columns[c] for n, c in zip(names, cols)})
        hashed[f"HK_{hub.upper()}"] = ["SOURCE_KEY"] + [n.upper() for n in names]
    for link, spec in vault.get("links", {}).items():
        dep = spec.get("dependent_keys", {})
        key_columns.update({n: columns[c] for n, c in dep.items()})
        hashed[f"LK_{link.upper()}"] = ["SOURCE_KEY"] + [
            n.upper() for h in spec["hubs"] for n in hub_key_names(h, vault["hubs"][h])] + [n.upper() for n in dep]
    for sat, spec in vault.get("satellites", {}).items():
        hashed[f"HD_{sat.upper()}"] = {"is_hashdiff": True, "columns": [c.upper() for c in satellite_columns(entity, spec)]}
    return key_columns, hashed


def _vault_models(entities: list[dict]) -> dict[str, tuple[str, dict, list[str]]]:
    """Hubs and links collect every entity that carries their key, so load order between entities does not matter."""
    common = {"src_ldts": "LOAD_DATETIME", "src_source": "RECORD_SOURCE"}
    models: dict[str, tuple[str, dict, list[str]]] = {}
    for e in entities:
        stage, vault, columns = f"stg_{e['entity']}", e["vault"], e["columns"]
        for hub, cols in vault["hubs"].items():
            args = {"src_pk": f"HK_{hub.upper()}", "src_nk": ["SOURCE_KEY"] + [n.upper() for n in hub_key_names(hub, cols)]}
            models.setdefault(f"hub_{hub}", ("hub", args, []))[2].append(stage)
        for link, spec in vault.get("links", {}).items():
            args = {"src_pk": f"LK_{link.upper()}", "src_fk": [f"HK_{h.upper()}" for h in spec["hubs"]]}
            if spec.get("dependent_keys"):
                args["src_extra_columns"] = [n.upper() for n in spec["dependent_keys"]]
            models.setdefault(f"link_{link}", ("link", args, []))[2].append(stage)
        for sat, spec in vault.get("satellites", {}).items():
            args = {
                "src_pk": f"HK_{spec['hub'].upper()}" if "hub" in spec else f"LK_{spec['link'].upper()}",
                "src_hashdiff": f"HD_{sat.upper()}",
                "src_payload": [c.upper() for c in satellite_columns(e, spec)],
                "src_eff": "EFFECTIVE_FROM",
            }
            models[f"sat_{sat}"] = ("sat", args, [stage])
    return {
        name: (macro, {**args, **common, "source_model": stages if macro != "sat" else stages[0]}, stages)
        for name, (macro, args, stages) in models.items()
    }


def _descriptions(entities: list[dict]) -> tuple[dict[str, str], dict[str, str]]:
    """One sentence per staging and vault model. They become table comments in Snowflake."""
    staging, vault, sources = {}, {}, {}
    for e in entities:
        name, text = e["entity"], e["description"]
        staging[f"base_{name}"] = f"{text}. Typed values of the period being loaded"
        staging[f"stg_{name}"] = f"{text}. Period being loaded, with Data Vault hash keys and hash differences"
        for hub in e["vault"]["hubs"]:
            sources.setdefault(hub, []).append(name)
        for link, spec in e["vault"].get("links", {}).items():
            parts = spec["hubs"] + list(spec.get("dependent_keys", {}))
            vault[f"link_{link}"] = f"Link between {', '.join(p.replace('_', ' ') for p in parts)}; one row per combination"
        for sat, spec in e["vault"].get("satellites", {}).items():
            parent = f"hub_{spec['hub']}" if "hub" in spec else f"link_{spec['link']}"
            text_ = "Personal data only, kept apart from the other columns" if spec.get("personal") else text
            vault[f"sat_{sat}"] = f"Satellite of {parent}, one row per change. {text_}"
    for hub, names in sources.items():
        vault[f"hub_{hub}"] = f"Hub with the unique business keys of {hub.replace('_', ' ')} in each source system, collected from: {', '.join(names)}"
    return staging, dict(sorted(vault.items()))


SOURCE_COLUMNS = [
    {"name": "SOURCE_KEY", "description": "Three-letter key of the source system; every hub has it", "tests": "[unique, not_null]"},
    {"name": "SOURCE_SYSTEM", "description": "Name of the source system, the first part of RECORD_SOURCE", "tests": "[unique, not_null]"},
    {"name": "DESCRIPTION", "description": "What the source delivers", "tests": ""},
    {"name": "RAW_SCHEMA", "description": "Schema with the source's files as delivered", "tests": ""},
]
HUB_SOURCE_KEY = {
    "name": "SOURCE_KEY", "description": "Source system the key belongs to, see REF_SOURCE. Part of the hash key",
    "tests": "[not_null, {relationships: {arguments: {to: \"ref('ref_source')\", field: SOURCE_KEY}}}]",
}


def _personal(column: str) -> dict:
    return {"name": column.upper(), "description": "Personal data", "tests": ""}


def _personal_columns(entities: list[dict]) -> dict[str, list[dict]]:
    """Model -> its columns with personal data. They get a comment, so the data can be found in every layer."""
    out: dict[str, list[dict]] = {}
    for e in entities:
        columns = [_personal(c["name"]) for c in e["columns"] if c.get("personal")]
        out[f"base_{e['entity']}"] = out[f"stg_{e['entity']}"] = columns
        for sat, spec in e["vault"].get("satellites", {}).items():
            out[f"sat_{sat}"] = [_personal(c) for c in satellite_columns(e, spec)] if spec.get("personal") else []
    return out


def _raw_schemas(platform: dict, entities: list[dict]) -> dict[str, str]:
    """Source system -> its raw schema, for the systems these entities come from."""
    return {e["source"]["system"]: raw_schema(platform, e) for e in sorted(entities, key=lambda e: e["source"]["system"])}


def render(meta: Metadata, env_name: str) -> dict[str, str]:
    platform, jinja = meta.platform, _jinja()
    meta.env = env = platform["environments"][env_name]
    schemas, landing = platform["schemas"], env["landing"]
    files: dict[str, str] = {}
    base = {
        "env": env, "env_name": env_name, "db": env["database"], "schemas": schemas, "landing": landing, "formats": platform["formats"],
        "control": f"{env['database']}.{schemas['control']}",
        "run_id": RUN_ID,
    }

    def put(path: str, template: str, source: str, **ctx) -> None:
        banner = f"Generated by sdg-meta from {source}. Do not edit."
        files[path] = jinja.get_template(template).render(**base, banner=banner, **ctx).rstrip() + "\n"

    entity_pipes: dict[str, set] = {}
    for pname, pipeline in sorted(meta.pipelines.items()):
        entities = [meta.entities[n] for n in sorted(meta.entities) if meta.entities[n]["pipeline"] == pname]
        if not entities:
            continue
        raw_schemas = _raw_schemas(platform, entities)
        if landing["mode"] != "local":  # only a local folder can be unpacked; cloud storage receives single files
            pipeline = {**pipeline, "archive": None}
        period = meta.period = period_expression(pipeline)
        source = f"metadata/pipelines/{pname}.yml"
        ctx = {"pipeline": {"archive": None, "tags": [], "max_active_tasks": 8, **pipeline}, "period": period, "raw_schemas": raw_schemas}
        for name in ("setup", "guard_period_order", "open_run"):
            put(f"generated/sql/{pname}/{name}.sql", f"{name}.sql", source, **ctx)
        put(f"generated/sql/{pname}/mark_loaded.sql", "set_status.sql", source, status="LOADED", **ctx)
        put(f"generated/sql/{pname}/close_run.sql", "set_status.sql", source, status="SUCCESS", **ctx)
        put(f"generated/sql/{pname}/record_failure.sql", "set_status.sql", source, status="FAILED", **ctx)

        items, manifest = [], []
        for e in entities:
            name = e["entity"]
            entity_pipes.setdefault(pname, set()).add(name)
            file = e["source"]["path"].replace("{period}", period)
            folder = f"{pname}/{name}"
            schema = raw_schema(platform, e)
            args = {**ctx, "e": e, "raw_schema": schema, "stage": f"{env['database']}.{schema}.{landing['stage']}", "file": file, "folder": file.rsplit("/", 1)[0] if "/" in file else "",
                    "table": f"{env['database']}.{schema}.{e['target']['table']}"}
            args["positions"] = ", ".join(f"t.${i}" for i in range(1, len(e["columns"]) + 1))
            origin = f"metadata/entities/{name}.yml"
            checks = _checks(e, meta)
            if landing["mode"] == "local":
                put(f"generated/sql/{folder}/upload.sql", "upload.sql", origin, **args)
            put(f"generated/sql/{folder}/load.sql", "load.sql", origin, **args)
            put(f"generated/sql/{folder}/checks.sql", "checks.sql", origin, checks=checks, **args)
            put(f"generated/sql/{folder}/gate.sql", "gate.sql", origin, **args)
            own = e.get("execution", {})
            defaults = []
            if "retries" in own:
                defaults.append(f'"retries": {own["retries"]}')
            if "retry_delay_minutes" in own:
                defaults.append(f'"retry_delay": timedelta(minutes={own["retry_delay_minutes"]})')
            if "timeout_minutes" in own:
                defaults.append(f'"execution_timeout": timedelta(minutes={own["timeout_minutes"]})')
            items.append({"entity": e, "file": file, "dir": folder, "format": platform["formats"][e["source"]["format"]],
                          "default_args": "{" + ", ".join(defaults) + "}"})
            manifest.append({
                "entity": name, "source": e["source"]["path"], "format": e["source"]["format"], "target": args["table"],
                "load_type": e["load"]["type"], "columns": {c["name"]: c["type"] for c in e["columns"]},
                "primary_key": e["primary_key"], "checked_after": dependencies(e),
                "checks": [{"name": c["name"], "severity": c["severity"]} for c in checks],
                "execution": {**pipeline["execution"], **own},
            })
            tags = [pname, name]
            key_columns, hashed = _staging(e)
            put(f"dbt/models/generated/staging/base_{name}.sql", "base.sql", origin, e=e, raw_schema=schema, key_columns=key_columns,
                source_key=meta.sources[e["source"]["system"]]["key"], record_source=f"{e['source']['system']}.{e['target']['table']}", tags=_py(tags))
            put(f"dbt/models/generated/staging/stg_{name}.sql", "stage.sql", origin, e=e, hashed=_hashes(hashed), tags=_py(tags))

        order = [(p, e["entity"], "check") for e in entities for p in dependencies(e) if p not in e.get("depends_on", [])]
        order += [(p, e["entity"], "load") for e in entities for p in sorted(e.get("depends_on", []))]
        y, m, d = map(int, pipeline["start_date"].split("-"))
        put(f"generated/dags/{pname}.py", "dag.py", f"{source} and metadata/entities", items=items, order=order,
            start_date=f"{y}, {m}, {d}", **ctx)
        files[f"generated/ingestion/{pname}.json"] = json.dumps(
            {"pipeline": pname, "environment": env_name, "archive": pipeline.get("archive"), "entities": manifest}, indent=2) + "\n"

    put("generated/dbt/profiles.yml", "profiles.yml", "metadata/platform.yml")
    put("dbt/dbt_project.yml", "dbt_project.yml", "metadata/platform.yml, metadata/sources.yml, metadata/pipelines and src/sdg_meta/templates/dbt_project.yml",
        source_keys={s: spec["key"] for s, spec in sorted(meta.sources.items())}, dbt_folders=[
        {"name": f, "schema": schemas[f], "tags": [*(p for p, d in sorted(meta.pipelines.items()) if f in d.get("dbt_folders", [])), f]}
        for f in HAND_WRITTEN])
    entities = [meta.entities[n] for n in sorted(meta.entities)]
    put("dbt/models/generated/staging/_sources.yml", "sources.yml", "metadata/entities", entities=entities,
        raw_schemas=_raw_schemas(platform, entities))
    staging, vault = _descriptions(entities)
    vault["ref_source"] = "Reference table of the source systems, one row per system, from metadata/sources.yml"
    columns = {name: [HUB_SOURCE_KEY] for name in vault if name.startswith("hub_")} | {"ref_source": SOURCE_COLUMNS} | _personal_columns(entities)
    for folder, descriptions in (("staging", staging), ("raw_vault", vault)):
        put(f"dbt/models/generated/{folder}/_models.yml", "models.yml", "metadata/entities", descriptions=descriptions, columns=columns)
    put("dbt/models/generated/raw_vault/ref_source.sql", "ref_source.sql", "metadata/sources.yml", tags=_py([*sorted(entity_pipes), "ref"]), sources=[
        {"system": s, "raw_schema": platform["schemas"]["raw"].replace("{source}", s), **spec} for s, spec in sorted(meta.sources.items())])
    personal_sats = {f"sat_{s}" for e in entities for s, spec in e["vault"].get("satellites", {}).items() if spec.get("personal")}
    for model, (macro, args, stages) in _vault_models(entities).items():
        owners = [s.removeprefix("stg_") for s in stages]
        pipes = sorted(p for p, names in entity_pipes.items() if names & set(owners))
        put(f"dbt/models/generated/raw_vault/{model}.sql", "vault.sql", ", ".join(f"metadata/entities/{o}.yml" for o in owners),
            schema=schemas["personal" if model in personal_sats else "raw_vault"], macro=macro, args={k: json.dumps(v) for k, v in args.items()}, tags=_py([*pipes, macro]))
    return files


def _hashes(value) -> str:
    """Mapping literal for dbt Jinja, one hash per line."""
    return "{\n" + "".join(f"    {json.dumps(k)}: {_py(v) if isinstance(v, list) else repr(v)},\n" for k, v in value.items()) + "}"


GENERATED_DIRS = ("generated", "dbt/models/generated")


def differences(root: Path, files: dict[str, str]) -> tuple[list[str], list[str]]:
    """Files whose text must change, and files on disk that nothing generates any more."""
    changed = [p for p, text in files.items() if not (root / p).exists() or (root / p).read_text(encoding="utf-8") != text]
    on_disk = [p for d in GENERATED_DIRS for p in (root / d).rglob("*") if p.is_file() and "__pycache__" not in p.parts]
    stale = [str(p.relative_to(root)) for p in on_disk if str(p.relative_to(root)) not in files]
    return sorted(changed), sorted(stale)


def write(root: Path, files: dict[str, str]) -> tuple[list[str], list[str]]:
    changed, stale = differences(root, files)
    for path in changed:
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(files[path], encoding="utf-8")
    for path in stale:
        (root / path).unlink()
    return changed, stale
