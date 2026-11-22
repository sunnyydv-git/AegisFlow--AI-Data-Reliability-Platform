"""Package the Kinesis-to-S3 Lambda handler without local caches or credentials."""

from __future__ import annotations

import argparse
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parents[1]
STREAMING_PACKAGE = ROOT / "ingestion" / "streaming"


def package(output: Path) -> Path:
    """Write a small Lambda ZIP containing the streaming Python package."""
    output = output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    modules = sorted(STREAMING_PACKAGE.glob("*.py"))
    if not modules or not (STREAMING_PACKAGE / "lambda_consumer.py").is_file():
        raise FileNotFoundError("the streaming Lambda package is incomplete")
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as archive:
        for module in modules:
            archive.write(module, module.relative_to(ROOT).as_posix())
    return output


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT / "dist" / "aegisflow_stream_lambda.zip",
    )
    args = parser.parse_args()
    print(package(args.output))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
