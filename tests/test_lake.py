"""Tests for berka_lakehouse.lake. A fake container stands in for Azure, so nothing leaves the laptop."""

import hashlib
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import IO, Any, cast

import pytest
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.filedatalake import FileSystemClient

from berka_lakehouse import lake
from berka_lakehouse.lake import compare, parse_checksums, sha256_chunks

GOOD = "a" * 64
OTHER = "b" * 64


def test_parse_checksums_keys_by_file_name() -> None:
    text = f"{GOOD}  data/raw/loan.asc\n{OTHER}  data/raw/trans.asc\n"

    assert parse_checksums(text) == {"loan.asc": GOOD, "trans.asc": OTHER}


def test_parse_checksums_skips_blank_lines_and_lowers_the_case() -> None:
    assert parse_checksums(f"\n{'A' * 64}  loan.asc\n\n") == {"loan.asc": GOOD}


@pytest.mark.parametrize(
    "line",
    [
        "not a checksum line",
        f"{GOOD} loan.asc",  # one space, not two
        f"{GOOD[:-1]}  loan.asc",  # 63 characters
        f"{'g' * 64}  loan.asc",  # not hex
        f"{GOOD}  ",  # no path
    ],
)
def test_parse_checksums_refuses_a_bad_line_and_says_which(line: str) -> None:
    with pytest.raises(ValueError, match="line 2"):
        parse_checksums(f"{GOOD}  ok.asc\n{line}\n")


def test_sha256_chunks_matches_hashing_it_all_at_once() -> None:
    data = b"Berka" * 1000

    assert (
        sha256_chunks([data[:7], data[7:4000], data[4000:]])
        == hashlib.sha256(data).hexdigest()
    )


def test_sha256_chunks_of_nothing() -> None:
    assert sha256_chunks([]) == hashlib.sha256(b"").hexdigest()


def test_compare_finds_nothing_when_all_match() -> None:
    assert compare({"a.asc": GOOD}, {"a.asc": GOOD}) == []


def test_compare_lists_every_problem_sorted_by_name() -> None:
    expected = {"b.asc": GOOD, "a.asc": GOOD, "d.asc": GOOD}
    found = {"b.asc": OTHER, "c.asc": GOOD, "d.asc": GOOD}

    assert compare(expected, found) == [
        "missing: a.asc",
        "differs: b.asc",
        "not expected: c.asc",
    ]


class FakeFile:
    def __init__(self, store: dict[str, bytes], name: str) -> None:
        self.store, self.name = store, name

    def upload_data(self, data: IO[bytes], overwrite: bool = False) -> None:
        assert overwrite
        self.store[self.name] = data.read()

    def download_file(self) -> Any:
        body = self.store[self.name]
        return SimpleNamespace(chunks=lambda: iter([body[:3], body[3:]]))


class FakeFileSystem:
    """Keeps files in a dict, with folders as Azure lists them."""

    def __init__(self) -> None:
        self.store: dict[str, bytes] = {}

    def get_file_client(self, name: str) -> FakeFile:
        return FakeFile(self.store, name)

    def get_paths(self, path: str) -> Iterator[Any]:
        if not any(name.startswith(path + "/") for name in self.store):
            raise ResourceNotFoundError("The specified path does not exist.")
        yield SimpleNamespace(name=path, is_directory=True)
        for name in sorted(self.store):
            if name.startswith(path + "/"):
                yield SimpleNamespace(name=name, is_directory=False)


def fake() -> tuple[FakeFileSystem, FileSystemClient]:
    fs = FakeFileSystem()
    return fs, cast(FileSystemClient, fs)


def test_upload_then_remote_checksums(tmp_path: Path) -> None:
    (tmp_path / "loan.asc").write_bytes(b"loan data")
    (tmp_path / "card.asc").write_bytes(b"card data")
    fs, client = fake()

    names = lake.upload(client, [tmp_path / "loan.asc", tmp_path / "card.asc"])

    assert names == ["card.asc", "loan.asc"]
    assert sorted(fs.store) == ["berka/raw/card.asc", "berka/raw/loan.asc"]
    assert lake.remote_checksums(client) == {
        "card.asc": hashlib.sha256(b"card data").hexdigest(),
        "loan.asc": hashlib.sha256(b"loan data").hexdigest(),
    }


def test_remote_checksums_of_a_folder_that_does_not_exist_yet() -> None:
    _, client = fake()

    assert lake.remote_checksums(client) == {}


def test_local_checksums_leaves_out_missing_files(tmp_path: Path) -> None:
    (tmp_path / "loan.asc").write_bytes(b"loan data")

    assert lake.local_checksums(tmp_path, ["loan.asc", "card.asc"]) == {
        "loan.asc": hashlib.sha256(b"loan data").hexdigest()
    }


def test_file_system_points_at_the_account_and_container() -> None:
    fs = lake.file_system("stberkatest", "landing")

    assert fs.url == "https://stberkatest.dfs.core.windows.net/landing"


@pytest.fixture
def project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeFileSystem:
    """A project folder with two raw files and their checksums, and a fake lake."""
    (tmp_path / "raw").mkdir()
    lines = []
    for name, body in [("loan.asc", b"loan data"), ("card.asc", b"card data")]:
        (tmp_path / "raw" / name).write_bytes(body)
        lines.append(f"{hashlib.sha256(body).hexdigest()}  data/raw/{name}")
    (tmp_path / "raw.sha256").write_text("\n".join(lines) + "\n")
    monkeypatch.chdir(tmp_path)
    fs, client = fake()
    monkeypatch.setattr(lake, "file_system", lambda account, container: client)
    return fs


def test_main_uploads_then_checks(
    project: FakeFileSystem, capsys: pytest.CaptureFixture[str]
) -> None:
    args = ["--account", "stberkatest", "--checksums", "raw.sha256"]

    assert lake.main(["upload", *args]) == 0
    assert lake.main(["check", *args]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "uploaded 2 files to landing/berka/raw",
        "2 files in landing/berka/raw match raw.sha256",
    ]


def test_main_check_fails_and_says_why(
    project: FakeFileSystem, capsys: pytest.CaptureFixture[str]
) -> None:
    args = ["--account", "stberkatest", "--checksums", "raw.sha256"]
    lake.main(["upload", *args])
    project.store["berka/raw/loan.asc"] = b"changed"
    del project.store["berka/raw/card.asc"]
    capsys.readouterr()

    assert lake.main(["check", *args]) == 1
    assert capsys.readouterr().out.splitlines() == [
        "missing: card.asc",
        "differs: loan.asc",
    ]


def test_main_upload_refuses_missing_or_changed_local_files(
    project: FakeFileSystem, capsys: pytest.CaptureFixture[str]
) -> None:
    Path("raw/card.asc").unlink()
    Path("raw/loan.asc").write_bytes(b"changed")

    assert (
        lake.main(["upload", "--account", "stberkatest", "--checksums", "raw.sha256"])
        == 1
    )
    assert project.store == {}
    assert capsys.readouterr().out.splitlines() == [
        "missing: card.asc in raw",
        "differs: loan.asc in raw",
        "nothing uploaded: fix the local files first",
    ]


def test_main_check_says_every_file_is_missing_before_any_upload(
    project: FakeFileSystem, capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        lake.main(["check", "--account", "stberkatest", "--checksums", "raw.sha256"])
        == 1
    )
    assert capsys.readouterr().out.splitlines() == [
        "missing: card.asc",
        "missing: loan.asc",
    ]
