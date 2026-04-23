"""
Plumbing verification for the epitopeprediction → mhcquant connector.
Does NOT run nextflow. Feeds a ConnectorExecutor a fake epp outdir + fake
MS samplesheet and checks the produced mhcquant samplesheet + caching.
"""
import csv
from pathlib import Path
import pytest

from nf_meta.engine.connector import ConnectorRegistry, ConnectorExecutor, ConnectorUse


REPO = Path(__file__).resolve().parents[2]


class FakeWorkflow:
    def __init__(self, name, version, params):
        self.name = name
        self.version = version
        self.params = params


@pytest.fixture
def fake_epp_outdir(tmp_path):
    """Mimic epp's --fasta_output layout: <outdir>/epytope/<sample>.fasta"""
    epytope_dir = tmp_path / "epp_out" / "epytope"
    epytope_dir.mkdir(parents=True)
    for sample in ("GBM_A", "GBM_B"):
        (epytope_dir / f"{sample}.fasta").write_text(
            f">{sample}_variant1\nMTEYKLVVVGAGGVGKSALTIQLIQNHFVDE\n"
        )
    return tmp_path / "epp_out"


@pytest.fixture
def ms_samplesheet(tmp_path, tsv_factory):
    return tsv_factory("ms_samples.tsv", [
        {"ID": "1", "Sample": "GBM_A", "Condition": "A",
         "ReplicateFileName": "/some/path/GBM_A_rep1.mzML"},
        {"ID": "2", "Sample": "GBM_A", "Condition": "A",
         "ReplicateFileName": "/some/path/GBM_A_rep2.mzML"},
        {"ID": "3", "Sample": "GBM_B", "Condition": "B",
         "ReplicateFileName": "/some/path/GBM_B_rep1.mzML"},
    ])


def _registry():
    return ConnectorRegistry.from_dir(REPO / "connectors")


def test_connector_produces_mhcquant_samplesheet(
    fake_epp_outdir, ms_samplesheet, tmp_path
):
    reg = _registry()
    defn = reg.get("epitopeprediction_to_mhcquant")
    use = ConnectorUse(use=defn.id, **{"with": {"ms_samplesheet": str(ms_samplesheet)}})
    src_wf = FakeWorkflow("nf-core/epitopeprediction", "dev",
                          {"outdir": str(fake_epp_outdir), "fasta_output": True})
    tgt_wf = FakeWorkflow("nf-core/mhcquant", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    out = ex.execute(defn, use, src_wf, tgt_wf)

    rows = list(csv.DictReader(out.open(), delimiter="\t"))
    assert len(rows) == 3
    # GBM_A has two replicates — both should reference the same fasta
    a_fastas = {r["Fasta"] for r in rows if r["Sample"] == "GBM_A"}
    assert len(a_fastas) == 1
    assert list(a_fastas)[0].endswith("GBM_A.fasta")
    # GBM_B is a separate fasta
    b_fastas = [r["Fasta"] for r in rows if r["Sample"] == "GBM_B"]
    assert len(b_fastas) == 1
    assert b_fastas[0].endswith("GBM_B.fasta")
    # Required mhcquant columns are all present
    assert set(rows[0]) == {"ID", "Sample", "Condition", "ReplicateFileName", "Fasta"}


def test_missing_fasta_fails_strict_join(
    fake_epp_outdir, tmp_path, tsv_factory
):
    """MS sample with no matching FASTA must fail loudly (strict-join)."""
    bad_meta = tsv_factory("bad.tsv", [
        {"ID": "1", "Sample": "NOT_IN_EPP", "Condition": "A",
         "ReplicateFileName": "/x.mzML"},
    ])
    reg = _registry()
    defn = reg.get("epitopeprediction_to_mhcquant")
    use = ConnectorUse(use=defn.id, **{"with": {"ms_samplesheet": str(bad_meta)}})
    src_wf = FakeWorkflow("nf-core/epitopeprediction", "dev",
                          {"outdir": str(fake_epp_outdir)})
    tgt_wf = FakeWorkflow("nf-core/mhcquant", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    with pytest.raises(ValueError, match="no matching"):
        ex.execute(defn, use, src_wf, tgt_wf)


def test_second_run_is_cache_hit(
    fake_epp_outdir, ms_samplesheet, tmp_path
):
    reg = _registry()
    defn = reg.get("epitopeprediction_to_mhcquant")
    use = ConnectorUse(use=defn.id, **{"with": {"ms_samplesheet": str(ms_samplesheet)}})
    src_wf = FakeWorkflow("nf-core/epitopeprediction", "dev",
                          {"outdir": str(fake_epp_outdir)})
    tgt_wf = FakeWorkflow("nf-core/mhcquant", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    p1 = ex.execute(defn, use, src_wf, tgt_wf)
    mt1 = p1.stat().st_mtime_ns
    p2 = ex.execute(defn, use, src_wf, tgt_wf)
    assert p1 == p2
    assert p2.stat().st_mtime_ns == mt1  # not rewritten
