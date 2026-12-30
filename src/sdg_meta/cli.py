"""Command line: sdg-meta validate | build | check"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from .loader import MetadataError, load
from .render import differences, render, write


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="sdg-meta", description=__doc__)
    parser.add_argument("command", choices=["validate", "build", "check"],
                        help="validate: check the metadata. build: also write the files. check: fail if the files are out of date")
    parser.add_argument("--env", default="dev", help="environment from metadata/platform.yml (default: dev)")
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="project folder (default: current folder)")
    args = parser.parse_args(argv)
    root = args.root.resolve()

    try:
        meta = load(root)
        environments = meta.platform["environments"]
        if args.env not in environments:
            raise MetadataError([f"--env: '{args.env}' is not in metadata/platform.yml. Allowed: {', '.join(environments)}"])
    except MetadataError as err:
        print(f"Metadata has {len(err.problems)} problem(s). Nothing was generated.", file=sys.stderr)
        for problem in err.problems:
            print(f"  {problem}", file=sys.stderr)
        return 1

    skipped = f"; disabled: {', '.join(meta.disabled)}" if meta.disabled else ""
    print(f"Metadata is valid: {len(meta.pipelines)} pipeline(s), {len(meta.entities)} entities{skipped}")
    if args.command == "validate":
        return 0
    files = render(meta, args.env)
    if args.command == "check":
        changed, stale = differences(root, files)
        for path in changed:
            print(f"  out of date: {path}", file=sys.stderr)
        for path in stale:
            print(f"  no longer generated: {path}", file=sys.stderr)
        if changed or stale:
            print("Run 'sdg-meta build' and commit the result.", file=sys.stderr)
            return 1
        print(f"{len(files)} generated files are up to date")
        return 0
    changed, stale = write(root, files)
    print(f"{len(files)} files for '{args.env}': {len(changed)} written, {len(stale)} removed, {len(files) - len(changed)} unchanged")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
