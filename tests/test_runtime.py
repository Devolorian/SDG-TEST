import zipfile

import pytest

from sdg_meta.runtime import SourceFileError, check_source_file, unpack_archive

COLUMNS = ["a", "b"]


def check(path):
    check_source_file(str(path), COLUMNS, ",", '"', "UTF8")


@pytest.mark.parametrize("header, message", [
    ("a", "missing: b"), ("a,b,c", "not described: c"), ("b,a", "order differs"), ("", "missing: a, b"),
])
def test_header_must_match(tmp_path, header, message):
    (tmp_path / "f.csv").write_text(header + "\n1,2\n")
    with pytest.raises(SourceFileError, match=message):
        check(tmp_path / "f.csv")


def test_good_header_and_missing_file(tmp_path):
    (tmp_path / "f.csv").write_text("\ufeffA,B\n1,Atlântica\n", encoding="utf-8")
    check(tmp_path / "f.csv")
    with pytest.raises(SourceFileError, match="not found"):
        check(tmp_path / "other.csv")


def test_unpack(tmp_path):
    with zipfile.ZipFile(tmp_path / "202512_sample.zip", "w") as zf:
        zf.writestr("f.csv", "a,b")
        zf.writestr("../evil.csv", "x")
    unpack_archive(str(tmp_path), "202512_sample.zip", ["202512/f.csv"])
    assert (tmp_path / "202512/f.csv").read_text() == "a,b"
    assert not (tmp_path.parent / "evil.csv").exists()
    with pytest.raises(SourceFileError, match="does not contain: g.csv"):
        unpack_archive(str(tmp_path), "202512_sample.zip", ["202512/g.csv"])
    unpack_archive(str(tmp_path), "none.zip", ["202512/f.csv"])  # already unpacked
    with pytest.raises(SourceFileError, match="not unpacked either"):
        unpack_archive(str(tmp_path), "none.zip", ["202601/f.csv"])
