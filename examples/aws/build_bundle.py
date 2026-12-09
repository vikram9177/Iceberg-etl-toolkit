"""Build the Glue 5 wheel bundle from the repository root."""

import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile


def main():
    dist = Path("dist/glue")
    with TemporaryDirectory() as directory:
        subprocess.run(
            [sys.executable, "-m", "build", "--wheel", "--outdir", directory],
            check=True,
        )
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pip",
                "download",
                "--only-binary=:all:",
                "--platform",
                "manylinux2014_x86_64",
                "--implementation",
                "cp",
                "--python-version",
                "311",
                "--abi",
                "cp311",
                "--dest",
                directory,
                "PyYAML==6.0.3",
            ],
            check=True,
        )
        dist.mkdir(parents=True, exist_ok=True)
        with ZipFile(dist / "iceberg-etl.gluewheels.zip", "w", ZIP_DEFLATED) as bundle:
            for wheel in sorted(Path(directory).glob("*.whl")):
                bundle.write(wheel, wheel.name)


if __name__ == "__main__":
    main()
