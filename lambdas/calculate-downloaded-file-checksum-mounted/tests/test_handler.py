"""
Unit tests for the downloaded-file checksum lambda, exercised through the SDK's in-memory
test helpers (`onedata_lambda_sdk.testing`) -- no Docker, no provider, no real `/out`.
"""

__author__ = "Bartosz Walkowicz"
__copyright__ = "Copyright (C) 2026 Onedata (onedata.org)"
__license__ = "This software is released under the MIT license cited in LICENSE.txt"

import hashlib
import zlib
from pathlib import Path
from typing import Any

import pytest
from onedata_lambda_sdk import JobException
from onedata_lambda_sdk.testing import build_job_context, build_jobs

from calculate_downloaded_file_checksum_mounted import handler
from calculate_downloaded_file_checksum_mounted.handler import handle


def _download_info(destination_path: str, size: int = 0) -> dict[str, Any]:
    return {
        "downloadInfo": {
            "sourceUrl": f"https://example.org/{destination_path}",
            "destinationPath": destination_path,
            "size": size,
        }
    }


def _seed_file(mount_point: Path, destination_path: str, data: bytes) -> Path:
    file_path = mount_point / destination_path
    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_bytes(data)
    return file_path


@pytest.fixture
def mount_point(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    mp = tmp_path / "mnt"
    mp.mkdir()
    monkeypatch.setenv("ONECLIENT_MOUNT_POINT", str(mp))
    return mp


def test_sha256_checksum(mount_point: Path) -> None:
    data = b"hello onedata\n" * 1000
    _seed_file(mount_point, "space/data/file.bin", data)

    rc = build_job_context(config={"algorithm": "sha256", "metadataKey": ""})
    results = handle(build_jobs([_download_info("space/data/file.bin", len(data))]), rc.context)

    # The file is addressed, and reported, by its destination path under the mount.
    assert results == [
        {
            "result": {
                "filePath": "space/data/file.bin",
                "algorithm": "sha256",
                "checksum": hashlib.sha256(data).hexdigest(),
            }
        }
    ]
    # One BytesProcessed (single chunk) + one FilesProcessed measurement on the stats stream.
    ts_names = [m["tsName"] for m in rc.streams["stats"]]
    assert ts_names.count("filesProcessed") == 1
    assert ts_names.count("bytesProcessed") == 1
    # @per_job heartbeats once per completed job.
    assert rc.heartbeats >= 1


def test_adler32_checksum(mount_point: Path) -> None:
    data = b"some bytes for adler" * 10
    _seed_file(mount_point, "space/file.bin", data)

    rc = build_job_context(config={"algorithm": "adler32", "metadataKey": ""})
    results = handle(build_jobs([_download_info("space/file.bin")]), rc.context)

    assert results[0]["result"]["checksum"] == format(zlib.adler32(data), "x")


def test_missing_file_yields_none_checksum(mount_point: Path) -> None:
    rc = build_job_context(config={"algorithm": "md5", "metadataKey": ""})
    results = handle(build_jobs([_download_info("space/does-not-exist")]), rc.context)

    assert results == [
        {"result": {"filePath": "space/does-not-exist", "algorithm": "md5", "checksum": None}}
    ]
    # A missing/non-regular file is not checksummed, so nothing is streamed for it -- no
    # bytesProcessed and (matching v2) no filesProcessed.
    assert rc.streams["stats"] == []


def test_directory_yields_none_checksum(mount_point: Path) -> None:
    (mount_point / "space" / "dir").mkdir(parents=True)

    rc = build_job_context(config={"algorithm": "md5", "metadataKey": ""})
    results = handle(build_jobs([_download_info("space/dir")]), rc.context)

    assert results[0]["result"]["checksum"] is None
    assert rc.streams["stats"] == []


def test_unsupported_algorithm_fails_batch(mount_point: Path) -> None:
    _seed_file(mount_point, "space/file.bin", b"x")

    rc = build_job_context(config={"algorithm": "crc32", "metadataKey": ""})
    # The algorithm is validated once per batch (the precondition), so an unsupported one
    # fails the whole batch with a JobException -- which run() turns into a clean top-level
    # {"exception": ...} -- rather than a per-job AtmException repeated across every job.
    with pytest.raises(JobException):
        handle(build_jobs([_download_info("space/file.bin")]), rc.context)


def test_batch_isolates_per_job_failures(mount_point: Path) -> None:
    _seed_file(mount_point, "space/ok.bin", b"good content")

    rc = build_job_context(config={"algorithm": "md5", "metadataKey": ""})
    # Second job's args are malformed (no "destinationPath") -> KeyError inside the handler
    # -> AtmException for that job only; the first job still succeeds.
    results = handle(
        build_jobs([_download_info("space/ok.bin"), {"downloadInfo": {}}]),
        rc.context,
    )

    assert results[0]["result"]["checksum"] == hashlib.md5(b"good content").hexdigest()
    assert "exception" in results[1]


def test_xattr_metadata_written(mount_point: Path) -> None:
    import xattr

    data = b"checksum me please"
    target = _seed_file(mount_point, "space/file.bin", data)

    # The local temp filesystem may not support user extended attributes; skip if so.
    try:
        xattr.xattr(str(target)).set("user.probe", b"1")
    except OSError:
        pytest.skip("filesystem does not support extended attributes")

    rc = build_job_context(config={"algorithm": "md5", "metadataKey": "user.onedata.checksum"})
    results = handle(build_jobs([_download_info("space/file.bin")]), rc.context)

    expected = hashlib.md5(data).hexdigest()
    assert results[0]["result"]["checksum"] == expected
    assert xattr.xattr(str(target)).get("user.onedata.checksum") == expected.encode()


def test_failed_xattr_fails_the_job_and_still_counts_the_file(
    mount_point: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _ReadOnlyXattr:
        def __init__(self, _path: str) -> None:
            pass

        def set(self, _name: str, _value: bytes) -> None:
            raise OSError("Operation not supported")

    _seed_file(mount_point, "space/file.bin", b"checksum me please")
    monkeypatch.setattr(handler.xattr, "xattr", _ReadOnlyXattr)

    rc = build_job_context(config={"algorithm": "md5", "metadataKey": "user.onedata.checksum"})
    results = handle(build_jobs([_download_info("space/file.bin")]), rc.context)

    # A JobException: the job's entry is the message, without a traceback.
    assert results == [
        {
            "exception": (
                "Failed to set xattr 'user.onedata.checksum' on the file: Operation not supported"
            )
        }
    ]
    # A regular file counts as processed even when storing its checksum failed.
    ts_names = [m["tsName"] for m in rc.streams["stats"]]
    assert ts_names.count("filesProcessed") == 1
