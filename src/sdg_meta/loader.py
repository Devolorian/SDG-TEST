"""Read the YAML metadata, check it, and report every problem with file and line."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from difflib import get_close_matches
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

NAME_ONLY = "lower case letters, digits and underscores, starting with a letter"


class MetadataError(Exception):
    def __init__(self, problems: list[str]):
        self.problems = problems
        super().__init__("\n".join(problems))


class _Loader(yaml.SafeLoader):
    """SafeLoader that rejects repeated keys instead of keeping the last one."""

    def construct_mapping(self, node, deep=False):
        seen = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=True)
            if key in seen:
                raise yaml.constructor.ConstructorError(None, None, f"key '{key}' is repeated", key_node.start_mark)
            seen.add(key)
        return super().construct_mapping(node, deep)


@dataclass
class Document:
    """One YAML file plus the node tree needed to point at a line."""

    path: Path
    label: str
    data: dict
    node: yaml.Node

    def line(self, path) -> int:
        node = self.node
        line = node.start_mark.line + 1
        for part in path:
            if isinstance(node, yaml.MappingNode):
                match = next(((k, v) for k, v in node.value if k.value == str(part)), None)
                if match is None:
                    break
                line, node = match[0].start_mark.line + 1, match[1]
            elif isinstance(node, yaml.SequenceNode) and isinstance(part, int) and part < len(node.value):
                node = node.value[part]
                line = node.start_mark.line + 1
            else:
                break
        return line

    def problem(self, path, message: str) -> str:
        where = "".join(f"[{p}]" if isinstance(p, int) else f".{p}" for p in path).lstrip(".")
        return f"{self.label}:{self.line(path)}: {where + ': ' if where else ''}{message}"


@dataclass
class Metadata:
    platform: dict
    pipelines: dict[str, dict]
    entities: dict[str, dict]  # enabled entities only
    sources: dict[str, dict]   # source system -> key and description
    disabled: list[str] = field(default_factory=list)
    env: dict = field(default_factory=dict)      # set while rendering
    period: str = ""                            # set while rendering


def _hint(value, options) -> str:
    close = get_close_matches(str(value), [str(o) for o in options], n=1)
    return f" Did you mean '{close[0]}'?" if close else ""


def _read(path: Path, root: Path, problems: list[str]) -> Document | None:
    label = str(path.relative_to(root))
    try:
        text = path.read_text(encoding="utf-8")
        node = yaml.compose(text, Loader=_Loader)
        data = yaml.load(text, Loader=_Loader)
    except FileNotFoundError:
        problems.append(f"{label}: file not found")
        return None
    except yaml.MarkedYAMLError as err:
        mark = err.problem_mark or err.context_mark
        problems.append(f"{label}:{mark.line + 1 if mark else 1}: not valid YAML: {err.problem}")
        return None
    if not isinstance(data, dict):
        problems.append(f"{label}:1: expected a mapping of settings, found {type(data).__name__}")
        return None
    return Document(path, label, data, node)


def _schema_problems(doc: Document, schema: dict) -> list[str]:
    out = []
    for err in Draft202012Validator(schema).iter_errors(doc.data):
        path = list(err.absolute_path)
        if err.validator == "additionalProperties":
            allowed = err.schema.get("properties", {})
            for key in sorted(set(err.instance) - set(allowed)):
                out.append(doc.problem(path + [key], f"unknown setting.{_hint(key, allowed)} Allowed: {', '.join(allowed)}"))
        elif err.validator == "required":
            missing = [k for k in err.validator_value if k not in err.instance]
            message = f"required setting '{missing[0]}' is missing" if len(missing) == 1 else (
                "required settings are missing: " + ", ".join(missing))
            out.append(doc.problem(path, message))
        elif err.validator == "enum":
            options = err.validator_value
            out.append(doc.problem(path, f"'{err.instance}' is not allowed.{_hint(err.instance, options)} Allowed: {', '.join(map(str, options))}"))
        elif err.validator == "pattern":
            pattern = err.validator_value
            if pattern == "^[a-z][a-z0-9_]*$":
                need = NAME_ONLY
            elif pattern.startswith("^(string|integer"):
                need = "one of string, integer, date, timestamp, boolean, decimal(precision,scale)"
            elif "period" in pattern:
                need = "a relative path that contains {period}"
            elif pattern == "^[A-Z]{3}$":
                need = "three capital letters"
            else:
                need = f"text matching {pattern}"
            out.append(doc.problem(path, f"'{err.instance}' is not valid; expected {need}"))
        else:
            out.append(doc.problem(path, err.message))
    # Several missing keys in one mapping raise one error each with the same text.
    return list(dict.fromkeys(out))


def _entity_problems(doc: Document, docs: dict[str, Document], pipelines: dict, platform: dict, sources: dict) -> list[str]:
    e, out = doc.data, []
    say = lambda path, msg: out.append(doc.problem(path, msg))  # noqa: E731
    names = [c["name"] for c in e["columns"]]
    columns = {c["name"]: c for c in e["columns"]}

    if doc.path.stem != e["entity"]:
        say(["entity"], f"'{e['entity']}' must match the file name '{doc.path.stem}.yml'")
    for i, name in enumerate(names):
        if name in names[:i]:
            say(["columns", i, "name"], f"column '{name}' is listed twice")
        m = re.fullmatch(r"decimal\((\d+),(\d+)\)", e["columns"][i]["type"])
        if m and not (1 <= int(m[1]) <= 38 and int(m[2]) <= int(m[1])):
            say(["columns", i, "type"], "precision must be 1 to 38 and scale no larger than precision")

    def known(path, cols):
        for i, col in enumerate(cols):
            if col not in columns:
                say(path + [i], f"column '{col}' is not in 'columns'.{_hint(col, names)}")

    path = e["source"]["path"]
    if path.startswith("/") or ".." in path or path.count("{") != 1 or path.count("}") != 1:
        say(["source", "path"], f"'{path}' must be a relative path with {{period}} as its only placeholder")
    if e["pipeline"] not in pipelines:
        say(["pipeline"], f"pipeline '{e['pipeline']}' does not exist.{_hint(e['pipeline'], pipelines)}")
    if e["source"]["system"] not in sources:
        say(["source", "system"], f"'{e['source']['system']}' is not in metadata/sources.yml.{_hint(e['source']['system'], sources)}")
    others = {name: layer for layer, name in platform["schemas"].items() if layer != "raw"}
    if raw_schema(platform, e) in others:  # for example RAW_{source} with the system VAULT
        say(["source", "system"], f"raw schema '{raw_schema(platform, e)}' is already the {others[raw_schema(platform, e)]} schema in platform.yml")
    if e["source"]["format"] not in platform["formats"]:
        say(["source", "format"], f"format '{e['source']['format']}' is not in platform.yml.{_hint(e['source']['format'], platform['formats'])}")
    known(["primary_key"], e["primary_key"])
    for i, col in enumerate(e["primary_key"]):
        if columns.get(col, {}).get("nullable"):
            say(["primary_key", i], f"key column '{col}' cannot be nullable")

    vault = e["vault"]
    hubs, links, sats = vault["hubs"], vault.get("links", {}), vault.get("satellites", {})
    for hub, cols in hubs.items():
        known(["vault", "hubs", hub], cols)
        for i, col in enumerate(cols):
            if columns.get(col, {}).get("nullable"):
                say(["vault", "hubs", hub, i], f"business key column '{col}' cannot be nullable")
    for link, spec in links.items():
        for i, hub in enumerate(spec["hubs"]):
            if hub not in hubs:
                say(["vault", "links", link, "hubs", i], f"hub '{hub}' is not in this file's 'vault.hubs'.{_hint(hub, hubs)}")
        for key, col in spec.get("dependent_keys", {}).items():
            if col not in columns:
                say(["vault", "links", link, "dependent_keys", key], f"column '{col}' is not in 'columns'.{_hint(col, names)}")
            elif columns[col].get("nullable"):
                say(["vault", "links", link, "dependent_keys", key], f"key column '{col}' cannot be nullable")
    for sat, spec in sats.items():
        at = ["vault", "satellites", sat]
        if ("hub" in spec) == ("link" in spec):
            say(at, "set either 'hub' or 'link' as the parent, not both")
            continue
        kind = "hub" if "hub" in spec else "link"
        pool = hubs if kind == "hub" else links
        if spec[kind] not in pool:
            say(at + [kind], f"{kind} '{spec[kind]}' is not in this file's 'vault.{kind}s'.{_hint(spec[kind], pool)}")
            continue
        known(at + ["columns"], spec.get("columns", []))
        for i, col in enumerate(spec.get("columns", [])):
            if col in columns and bool(columns[col].get("personal")) != bool(spec.get("personal")):
                say(at + ["columns", i], f"column '{col}' is personal and needs a satellite with 'personal: true'" if columns[col].get("personal")
                    else f"column '{col}' is not marked 'personal: true', but this satellite is only for personal data")
        if not satellite_columns(e, spec):
            say(at, "no columns are left for the satellite after removing the parent's key")

    vault_keys = [(["vault", "hubs", h], n) for h, cols in hubs.items() for n in hub_key_names(h, cols)]
    vault_keys += [(["vault", "links", k, "dependent_keys", d], d) for k, spec in links.items() for d in spec.get("dependent_keys", {})]
    for at, name in vault_keys:
        if name == "source_key":
            say(at, "'source_key' is reserved for the key of the source system; use another name")

    keys = {c for cols in hubs.values() for c in cols} | {c for spec in links.values() for c in spec.get("dependent_keys", {}).values()} | set(e["primary_key"])
    protected = {c for spec in sats.values() if spec.get("personal") for c in spec.get("columns") or columns}
    for i, col in enumerate(e["columns"]):
        if col.get("personal") and col["name"] in keys:
            say(["columns", i, "personal"], f"key column '{col['name']}' cannot be personal: keys are copied to hubs and links and cannot be erased there")
        elif col.get("personal") and col["name"] not in protected:
            say(["columns", i, "personal"], f"column '{col['name']}' is personal, but no satellite with 'personal: true' holds it")

    generated = {"source_key", "record_source", "load_datetime", "effective_from"} | {f"hk_{h}" for h in hubs}
    generated |= {f"lk_{k}" for k in links} | {f"hd_{s}" for s in sats}
    generated |= {name for h, cols in hubs.items() for name in hub_key_names(h, cols)}
    generated |= {k for spec in links.values() for k in spec.get("dependent_keys", {})}
    for i, name in enumerate(names):
        if name in generated:
            say(["columns", i, "name"], f"'{name}' is also the name of a generated Data Vault column; rename the hub, link or dependent key")

    seen = set()
    for i, check in enumerate(e.get("checks", [])):
        at = ["checks", i]
        if check["name"] in seen:
            say(at + ["name"], f"check '{check['name']}' is listed twice")
        seen.add(check["name"])
        if ("foreign_key" in check) == ("expression" in check):
            say(at, "set either 'foreign_key' with 'references', or 'expression'")
            continue
        if "expression" in check:
            if ";" in check["expression"] or "--" in check["expression"] or "/*" in check["expression"]:
                say(at + ["expression"], "must be a single SQL condition without ';' or comments")
            if "references" in check:
                say(at + ["references"], "'references' is only used with 'foreign_key'")
            if "every_parent" in check:
                say(at + ["every_parent"], "'every_parent' is only used with 'foreign_key'")
            continue
        known(at + ["foreign_key"], check["foreign_key"])
        if "references" not in check:
            say(at, "'foreign_key' needs 'references' with the parent entity")
            continue
        ref = check["references"]
        parent = _peer(ref, doc, docs, at + ["references"], out)
        if parent:
            keys = parent["primary_key"]
            if len(keys) != len(check["foreign_key"]):
                say(at + ["foreign_key"], f"has {len(check['foreign_key'])} column(s), but the key of '{ref}' has {len(keys)}: {', '.join(keys)}")
            else:
                ptypes = {c["name"]: c["type"] for c in parent["columns"]}
                for j, (col, key) in enumerate(zip(check["foreign_key"], keys)):
                    if col in columns and key in ptypes and columns[col]["type"] != ptypes[key]:
                        say(at + ["foreign_key", j], f"type {columns[col]['type']} of '{col}' differs from type {ptypes[key]} of '{ref}.{key}'")
    for i, dep in enumerate(e.get("depends_on", [])):
        _peer(dep, doc, docs, ["depends_on", i], out)
    return out


def _peer(name: str, doc: Document, docs: dict[str, Document], path, out: list[str]) -> dict | None:
    """The entity a file points at, if it can be used in the same pipeline."""
    if name not in docs:
        out.append(doc.problem(path, f"entity '{name}' does not exist.{_hint(name, docs)}"))
        return None
    peer = docs[name].data
    if not peer.get("enabled", True):
        out.append(doc.problem(path, f"entity '{name}' is disabled (enabled: false)"))
        return None
    if peer["pipeline"] != doc.data["pipeline"]:
        out.append(doc.problem(path, f"entity '{name}' belongs to another pipeline, '{peer['pipeline']}'"))
        return None
    return peer


def _shared_problems(docs: list[Document]) -> list[str]:
    """Rules across files: unique targets, and one shape for each shared hub and link."""
    out, tables, sats, paths = [], {}, {}, {}
    hubs: dict[str, tuple] = {}
    links: dict[str, tuple] = {}
    for doc in docs:
        e = doc.data
        types = {c["name"]: c["type"] for c in e["columns"]}
        for store, key, path, what in (
            (tables, f"{e['source']['system']}.{e['target']['table']}", ["target", "table"], "table"),
            (paths, e["source"]["path"], ["source", "path"], "source file"),
        ):
            if key in store:
                out.append(doc.problem(path, f"{what} '{key}' is already used by {store[key]}"))
            store.setdefault(key, doc.label)
        for sat in e["vault"].get("satellites", {}):
            if sat in sats:
                out.append(doc.problem(["vault", "satellites", sat], f"satellite '{sat}' is already defined in {sats[sat]}"))
            sats.setdefault(sat, doc.label)
        for hub, cols in e["vault"]["hubs"].items():
            shape = [types.get(c) for c in cols]
            first = hubs.setdefault(hub, (shape, doc.label))
            if shape != first[0]:
                out.append(doc.problem(["vault", "hubs", hub], f"key types ({', '.join(map(str, shape))}) differ from {first[1]} ({', '.join(map(str, first[0]))}); the same key would get a different hash"))
        for link, spec in e["vault"].get("links", {}).items():
            dep = spec.get("dependent_keys", {})
            shape = (spec["hubs"], [(k, types.get(c)) for k, c in dep.items()])
            first = links.setdefault(link, (shape, doc.label))
            if shape != first[0]:
                out.append(doc.problem(["vault", "links", link], f"hubs or dependent keys differ from the definition in {first[1]}"))
    return out


def raw_schema(platform: dict, entity: dict) -> str:
    """Each source system has its own schema, so two systems can deliver tables with the same name."""
    return platform["schemas"]["raw"].replace("{source}", entity["source"]["system"])


def hub_key_names(hub: str, cols: list[str]) -> list[str]:
    return [f"{hub}_key"] if len(cols) == 1 else [f"{hub}_key_{i}" for i in range(1, len(cols) + 1)]


def satellite_columns(entity: dict, spec: dict) -> list[str]:
    if spec.get("columns"):
        return spec["columns"]
    vault = entity["vault"]
    if "hub" in spec:
        keys = set(vault["hubs"][spec["hub"]])
    else:
        link = vault["links"][spec["link"]]
        keys = {c for h in link["hubs"] for c in vault["hubs"].get(h, [])} | set(link.get("dependent_keys", {}).values())
    # Other hubs' keys stay in the payload, so the satellite dates each change of
    # a relationship (for example, a customer moving to another country).
    personal = spec.get("personal", False)
    return [c["name"] for c in entity["columns"] if c["name"] not in keys and c.get("personal", False) == personal]


def dependencies(entity: dict) -> list[str]:
    """Entities that must be loaded before this one is checked."""
    refs = [c["references"] for c in entity.get("checks", []) if "references" in c]
    return sorted((set(refs) | set(entity.get("depends_on", []))) - {entity["entity"]})


def load(root: Path) -> Metadata:
    folder = root / "metadata"
    problems: list[str] = []
    schemas = {k: json.loads((folder / "schema" / f"{k}.schema.json").read_text()) for k in ("platform", "sources", "pipeline", "entity")}

    def read_all(paths, kind):
        docs = []
        for path in paths:
            doc = _read(path, root, problems)
            if doc:
                found = _schema_problems(doc, schemas[kind])
                problems.extend(found)
                if not found:
                    docs.append(doc)
        return docs

    # .yaml is easy to type by mistake and would otherwise be ignored silently.
    for path in sorted(folder.rglob("*.yaml")):
        problems.append(f"{path.relative_to(root)}: rename the file to end in .yml")
    platform = read_all([folder / "platform.yml"], "platform")
    sources = read_all([folder / "sources.yml"], "sources")
    pipelines = read_all(sorted((folder / "pipelines").glob("*.yml")), "pipeline")
    entities = read_all(sorted((folder / "entities").glob("*.yml")), "entity")
    if not list((folder / "entities").glob("*.yml")):
        problems.append("metadata/entities: no entity files found")
    if problems:  # Rules across files only make sense once every file has the right shape.
        raise MetadataError(problems)

    systems = sources[0].data["sources"]
    owner: dict[str, str] = {}
    for system, spec in systems.items():
        if owner.setdefault(spec["key"], system) != system:
            problems.append(sources[0].problem(["sources", system, "key"], f"key '{spec['key']}' is already used by {owner[spec['key']]}"))
    for doc in pipelines:
        if doc.path.stem != doc.data["pipeline"]:
            problems.append(doc.problem(["pipeline"], f"'{doc.data['pipeline']}' must match the file name '{doc.path.stem}.yml'"))
        if "archive" in doc.data and all(e["landing"]["mode"] != "local" for e in platform[0].data["environments"].values()):
            problems.append(doc.problem(["archive"], "archives are only unpacked in environments with landing.mode: local, and platform.yml has none"))
    pipes = {d.data["pipeline"]: d.data for d in pipelines}
    by_name = {d.path.stem: d for d in entities}
    enabled = [d for d in entities if d.data.get("enabled", True)]
    for doc in entities:
        problems.extend(_entity_problems(doc, by_name, pipes, platform[0].data, systems) if doc in enabled else [])
    problems.extend(_shared_problems(enabled))
    in_archive: dict[tuple, str] = {}
    for doc in enabled:
        if "archive" in pipes.get(doc.data["pipeline"], {}):
            name = doc.data["source"]["path"].rsplit("/", 1)[-1]
            first = in_archive.setdefault((doc.data["pipeline"], name), doc.label)
            if first != doc.label:
                problems.append(doc.problem(["source", "path"], f"file name '{name}' inside the archive is already used by {first}"))
    if not problems:
        try:
            TopologicalSorter({d.data["entity"]: dependencies(d.data) for d in enabled}).prepare()
        except CycleError as err:
            problems.append(f"metadata/entities: entities depend on each other in a circle: {' -> '.join(err.args[1])}")
    if problems:
        raise MetadataError(problems)
    return Metadata(platform[0].data, pipes, {d.data["entity"]: d.data for d in enabled}, systems,
                    [d.data["entity"] for d in entities if d not in enabled])
