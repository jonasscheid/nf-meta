import csv
from pathlib import Path
import pytest


@pytest.fixture
def tsv_factory(tmp_path):
    """Writes a TSV from a list of dicts; returns the path."""
    def _write(name: str, rows: list[dict], delimiter: str = "\t") -> Path:
        p = tmp_path / name
        with p.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]), delimiter=delimiter)
            writer.writeheader()
            writer.writerows(rows)
        return p
    return _write


@pytest.fixture
def fake_mhcquant_outdir(tmp_path, tsv_factory):
    """Mimics a mhcquant outdir with 3 per-sample result TSVs at root."""
    outdir = tmp_path / "mhcquant_out"
    outdir.mkdir()
    for sample in ["HepG2_A_1", "HepG2_A_2", "HepG2_A_3"]:
        p = outdir / f"{sample}.tsv"
        with p.open("w") as f:
            f.write("peptidoform\tsequence\tscore\n")
            f.write(f"PEPTIDE1\tPEPTIDE1\t0.01\n")
            f.write(f"PEPTIDE2\tPEPTIDE2\t0.02\n")
    return outdir
