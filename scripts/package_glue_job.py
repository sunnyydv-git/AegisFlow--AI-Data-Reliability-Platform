"""Package the Silver transformation library for AWS Glue --extra-py-files."""

from __future__ import annotations

import argparse
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile


def package(output: Path) -> Path:
    root = Path(__file__).resolve().parents[1]
    package_root = root / "processing"
    sources = [package_root / "__init__.py"] + sorted(
        path
        for path in (package_root / "silver").glob("*.py")
        if path.is_file()
    )
    output = output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as archive:
        for source in sources:
            archive.write(source, source.relative_to(root).as_posix())
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("dist/aegisflow_silver_lib.zip"),
        help="zip path for the Glue --extra-py-files artifact",
    )
    args = parser.parse_args()
    print(package(args.output))


if __name__ == "__main__":
    main()
