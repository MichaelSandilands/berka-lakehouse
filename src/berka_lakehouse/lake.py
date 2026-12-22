"""Upload Berka's raw files to the data lake, and check that what arrived matches the checksums."""

import argparse
import hashlib
import re
from collections.abc import Iterable, Sequence
from pathlib import Path

from azure.core.exceptions import ResourceNotFoundError
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient, FileSystemClient

# Where the raw files go inside the landing container.
RAW_FOLDER = "berka/raw"
# How much of a file to read at a time when checksumming it.
CHUNK = 4 * 1024 * 1024


def file_system(account: str, container: str) -> FileSystemClient:
    """A client for one container, signed in as whoever DefaultAzureCredential finds.

    On this laptop that is you, through `az login`. On Azure it would be a managed identity.
    No key or connection string is involved.
    """
    service = DataLakeServiceClient(
        f"https://{account}.dfs.core.windows.net", credential=DefaultAzureCredential()
    )
    return service.get_file_system_client(container)


def local_checksums(folder: Path, names: Iterable[str]) -> dict[str, str]:
    """The SHA-256 of each named file in a folder, by name; missing files are left out."""
    found = {}
    for name in names:
        path = folder / name
        if path.is_file():
            with path.open("rb") as data:
                found[name] = sha256_chunks(iter(lambda: data.read(CHUNK), b""))
    return found


def upload(fs: FileSystemClient, files: Iterable[Path]) -> list[str]:
    """Upload each file into RAW_FOLDER, replacing any copy already there; return the names."""
    names = []
    for path in sorted(files):
        with path.open("rb") as data:
            fs.get_file_client(f"{RAW_FOLDER}/{path.name}").upload_data(
                data, overwrite=True
            )
        names.append(path.name)
    return names


def remote_checksums(fs: FileSystemClient) -> dict[str, str]:
    """Download every file in RAW_FOLDER and return its SHA-256, by file name.

    A folder that doesn't exist yet holds nothing, so its result is empty.
    """
    found = {}
    try:
        for path in fs.get_paths(path=RAW_FOLDER):
            if path.is_directory:
                continue
            stream = fs.get_file_client(path.name).download_file()
            found[path.name.rsplit("/", 1)[-1]] = sha256_chunks(stream.chunks())
    except ResourceNotFoundError:
        return {}
    return found


def main(argv: Sequence[str] | None = None) -> int:
    """Upload the raw files, or check the lake's copies against data/raw.sha256."""
    parser = argparse.ArgumentParser(prog="lake-files", description=main.__doc__)
    parser.add_argument("action", choices=["upload", "check"])
    parser.add_argument("--account", required=True, help="the storage account's name")
    parser.add_argument("--container", default="landing")
    parser.add_argument("--checksums", type=Path, default=Path("data/raw.sha256"))
    args = parser.parse_args(argv)
    expected = parse_checksums(args.checksums.read_text())
    fs = file_system(args.account, args.container)
    if args.action == "upload":
        raw = args.checksums.parent / "raw"
        local = compare(expected, local_checksums(raw, expected))
        for problem in local:
            print(f"{problem} in {raw}")
        if local:
            print("nothing uploaded: fix the local files first")
            return 1
        names = upload(fs, (raw / name for name in expected))
        print(f"uploaded {len(names)} files to {args.container}/{RAW_FOLDER}")
        return 0
    problems = compare(expected, remote_checksums(fs))
    for problem in problems:
        print(problem)
    if problems:
        return 1
    print(
        f"{len(expected)} files in {args.container}/{RAW_FOLDER} match {args.checksums}"
    )
    return 0


def parse_checksums(text: str) -> dict[str, str]:
    """Read `sha256sum` output into {file name: checksum}.

    Raises:
        ValueError: if a line isn't a 64-character checksum, two spaces, then a path.
    """
    checksums = {}
    for number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        checksum, sep, path = line.partition("  ")
        if not (sep and path and re.fullmatch(r"[0-9a-fA-F]{64}", checksum)):
            raise ValueError(f"line {number} is not a checksum line: {line!r}")
        checksums[path.rsplit("/", 1)[-1]] = checksum.lower()
    return checksums


def sha256_chunks(chunks: Iterable[bytes]) -> str:
    """The SHA-256 of some data that arrives in pieces, as lower-case hex."""
    digest = hashlib.sha256()
    for chunk in chunks:
        digest.update(chunk)
    return digest.hexdigest()


def compare(expected: dict[str, str], found: dict[str, str]) -> list[str]:
    """Every difference between two {file name: checksum} maps, sorted by file name."""
    problems = []
    for name in sorted(expected.keys() | found.keys()):
        if name not in found:
            problems.append(f"missing: {name}")
        elif name not in expected:
            problems.append(f"not expected: {name}")
        elif found[name] != expected[name]:
            problems.append(f"differs: {name}")
    return problems
