"""Download and SHA-256-verify pinned Flink base and SQL connector JARs at image build time."""

from __future__ import annotations

import hashlib
import sys
import urllib.request
from pathlib import Path

# Base Hadoop classes needed in /opt/flink/lib before Iceberg catalog initialization.
LIB_JARS: dict[str, tuple[str, str]] = {
    "hadoop-client-api-3.3.6.jar": (
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-api/3.3.6/hadoop-client-api-3.3.6.jar",
        "f3d2347a6e1c6885d5bcfd4f60c3ac3810ec11068fc161e04329baabf412d963",
    ),
    "hadoop-client-runtime-3.3.6.jar": (
        "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.3.6/hadoop-client-runtime-3.3.6.jar",
        "15f01bc804294df06d2effc87de363a83cf589f50558bdbf48f72541ad8de854",
    ),
}

# SQL connectors and Iceberg/AWS bundles installed into /opt/flink/usrlib.
# Checksums verified against Maven Central release artifacts (.sha256 / .sha1).
USRLIB_JARS: dict[str, tuple[str, str]] = {
    "flink-sql-connector-kafka-3.4.0-1.20.jar": (
        "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar",
        "b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e",
    ),
    "flink-sql-avro-confluent-registry-1.20.4.jar": (
        "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/1.20.4/flink-sql-avro-confluent-registry-1.20.4.jar",
        "e862b44d32fcb34ac1aef3d63be963ae01c32a76d637fe85f7501a5b4c875bab",
    ),
    "iceberg-flink-runtime-1.20-1.10.2.jar": (
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.10.2/iceberg-flink-runtime-1.20-1.10.2.jar",
        "dc22b11a501cbf8551bfccb34ef787fd44060b4f57048cd469aee1e7e9a60483",
    ),
    "iceberg-aws-bundle-1.10.2.jar": (
        "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.2/iceberg-aws-bundle-1.10.2.jar",
        "a2395ab49bf87e971e5588db644194ac18e9c0e0b44a7ad5a422a97648a38415",
    ),
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download_and_verify(target_dir: Path, specs: dict[str, tuple[str, str]]) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    for name, (url, expected_sha256) in specs.items():
        dest = target_dir / name
        print(f"Downloading {name} -> {dest}", flush=True)
        urllib.request.urlretrieve(url, dest)
        actual = sha256_file(dest)
        if actual != expected_sha256:
            dest.unlink(missing_ok=True)
            raise SystemExit(
                f"SHA-256 mismatch for {name}: got {actual}, expected {expected_sha256}"
            )
        print(f"Verified {name} (sha256={actual[:16]}...)", flush=True)


def main() -> None:
    download_and_verify(Path("/opt/flink/lib"), LIB_JARS)
    download_and_verify(Path("/opt/flink/usrlib"), USRLIB_JARS)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Failed to install Flink JARs: {exc}", file=sys.stderr)
        sys.exit(1)
