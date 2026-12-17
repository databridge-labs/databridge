"""The documented quickstart works in an isolated directory."""

import csv
import subprocess
import sys
from pathlib import Path


def test_quickstart(tmp_path: Path) -> None:
    script = Path(__file__).resolve().parents[2] / "examples" / "quickstart.py"
    subprocess.run([sys.executable, str(script)], cwd=tmp_path, check=True)
    result = subprocess.run(
        [sys.executable, "-m", "databridge", "run", "quickstart-demo/pipeline.yaml"],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )
    assert "Rows loaded: 2" in result.stdout
    with (tmp_path / "quickstart-demo" / "customers.csv").open(newline="") as stream:
        assert list(csv.reader(stream)) == [
            ["customer_id", "name"],
            ["1", "Alice"],
            ["2", "Bob"],
        ]
