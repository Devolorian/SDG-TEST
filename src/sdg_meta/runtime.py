"""Python steps that the generated DAGs call. Kept free of Airflow so they can be tested alone."""
from __future__ import annotations

import csv
import shutil
import zipfile
from pathlib import Path

PYTHON_ENCODING = {"UTF8": "utf-8-sig", "ISO88591": "iso-8859-1", "WINDOWS1252": "cp1252"}


class SourceFileError(Exception):
    pass


def unpack_archive(root: str, archive: str, files: list[str]) -> list[str]:
    """Extract the expected files from the period's archive. `files` are paths under `root`."""
    archive_path = Path(root) / archive
    if not archive_path.exists():
        missing = [f for f in files if not (Path(root) / f).exists()]
        if missing:
            raise SourceFileError(f"{archive_path} not found, and these files are not unpacked either: {', '.join(missing)}")
        return files
    with zipfile.ZipFile(archive_path) as zf:
        members = {Path(m).name: m for m in zf.namelist() if not m.endswith("/")}
        missing = [f for f in files if Path(f).name not in members]
        if missing:
            raise SourceFileError(f"{archive_path} does not contain: {', '.join(Path(f).name for f in missing)}")
        for file in files:
            target = Path(root) / file
            target.parent.mkdir(parents=True, exist_ok=True)
            # Only the names listed in the metadata are written, so paths inside the archive cannot escape root.
            with zf.open(members[Path(file).name]) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst)
    return files


def check_source_file(path: str, columns: list[str], delimiter: str, quotechar: str, encoding: str) -> None:
    """Fail if the file is missing, its header is not exactly the described columns in order, or a row has too many or too few fields.

    The load maps columns by position, so a moved column would otherwise land in the wrong place. Snowflake does not report
    a wrong number of fields when COPY has a SELECT: it drops the extra ones and fills the missing ones with NULL.
    """
    if "://" in path:
        from airflow.sdk import ObjectStoragePath

        source = ObjectStoragePath(path)
    else:
        source = Path(path)
    if not source.exists():
        raise SourceFileError(f"Source file not found: {path}")
    with source.open("r", encoding=PYTHON_ENCODING[encoding], newline="") as fh:
        reader = csv.reader(fh, delimiter=delimiter, quotechar=quotechar, strict=True)
        found = [h.strip().lower() for h in next(reader, [])]
        if found == columns:
            _check_rows(path, reader, len(columns))
            return
    details = []
    if missing := [c for c in columns if c not in found]:
        details.append(f"missing: {', '.join(missing)}")
    if extra := [c for c in found if c not in columns]:
        details.append(f"not described: {', '.join(extra)}")
    if not details:
        details.append(f"order differs: file has {', '.join(found)}")
    raise SourceFileError(f"Header of {path} does not match the metadata. " + "; ".join(details))


def _check_rows(path: str, reader, width: int) -> None:
    bad = []
    try:
        for row in reader:
            if len(row) != width:
                bad.append(f"line {reader.line_num} has {len(row)}")
    except csv.Error as err:
        raise SourceFileError(f"{path}, line {reader.line_num}: not a valid CSV file: {err}") from err
    if bad:
        shown = "; ".join(bad[:5]) + (f"; and {len(bad) - 5} more" if len(bad) > 5 else "")
        raise SourceFileError(f"Rows of {path} do not have {width} fields: {shown}")
