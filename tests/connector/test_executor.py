import csv
from pathlib import Path
import pytest
from nf_meta.engine.connector.executor import ConnectorExecutor
from nf_meta.engine.connector.models import ConnectorDef, ConnectorUse


class FakeWorkflow:
    def __init__(self, name, version, params):
        self.name = name
        self.version = version
        self.params = params


def make_def(**overrides):
    base = dict(
        id="test_connector",
        version="0.1.0",
        requires={
            "source": {"name": "nf-core/mhcquant", "version": ">=2.7,<4.0"},
            "target": {"name": "nf-core/epitopeprediction", "version": ">=2.3"},
        },
        parameters={"metadata": {"type": "path", "required": True}},
        sources={
            "hits": {"type": "file_glob", "pattern": "${source:params:outdir}/*.tsv"},
            "meta": {"type": "tabular", "path": "${self.metadata}"},
        },
        pipeline=[{"type": "join", "left": "hits", "right": "meta",
                   "left_on": "_stem", "right_on": "Sample", "as": "joined"}],
        columns={
            "sample":    "${joined.Sample}",
            "alleles":   "${joined.alleles}",
            "mhc_class": "${joined.mhc_class}",
            "filename":  "${joined._path}",
        },
    )
    base.update(overrides)
    return ConnectorDef(**base)


def test_executor_runs_and_writes_samplesheet(fake_mhcquant_outdir, tsv_factory, tmp_path):
    meta = tsv_factory("sample_metadata.tsv", [
        {"Sample": "HepG2_A_1", "alleles": "HLA-A*02:01", "mhc_class": "I"},
        {"Sample": "HepG2_A_2", "alleles": "HLA-A*03:01", "mhc_class": "I"},
        {"Sample": "HepG2_A_3", "alleles": "HLA-B*07:02", "mhc_class": "I"},
    ])
    d = make_def()
    use = ConnectorUse(use="test_connector", **{"with": {"metadata": str(meta)}})
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    out_path = ex.execute(d, use, src_wf, tgt_wf)

    assert out_path.exists()
    rows = list(csv.DictReader(out_path.open(), delimiter="\t"))
    assert len(rows) == 3
    assert set(rows[0]) == {"sample", "alleles", "mhc_class", "filename"}
    samples = sorted(r["sample"] for r in rows)
    assert samples == ["HepG2_A_1", "HepG2_A_2", "HepG2_A_3"]


def test_cache_hit_on_second_call_same_inputs(fake_mhcquant_outdir, tsv_factory, tmp_path):
    meta = tsv_factory("m.tsv", [
        {"Sample": s, "alleles": "A", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    d = make_def()
    use = ConnectorUse(use="test_connector", **{"with": {"metadata": str(meta)}})
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    p1 = ex.execute(d, use, src_wf, tgt_wf)
    mt1 = p1.stat().st_mtime_ns
    p2 = ex.execute(d, use, src_wf, tgt_wf)
    assert p1 == p2
    assert p2.stat().st_mtime_ns == mt1  # file wasn't rewritten


def test_cache_invalidates_on_param_change(fake_mhcquant_outdir, tsv_factory, tmp_path):
    meta1 = tsv_factory("m1.tsv", [
        {"Sample": s, "alleles": "A", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    meta2 = tsv_factory("m2.tsv", [
        {"Sample": s, "alleles": "B", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    d = make_def()
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})

    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    p1 = ex.execute(d, ConnectorUse(use="x", **{"with": {"metadata": str(meta1)}}),
                    src_wf, tgt_wf)
    p2 = ex.execute(d, ConnectorUse(use="x", **{"with": {"metadata": str(meta2)}}),
                    src_wf, tgt_wf)
    assert p1 != p2  # different metadata → different output path


def test_missing_required_parameter_fails(tmp_path, fake_mhcquant_outdir):
    d = make_def()
    use = ConnectorUse(use="test_connector")  # no 'with' → missing required 'metadata'
    src_wf = FakeWorkflow("nf-core/mhcquant", "dev",
                          {"outdir": str(fake_mhcquant_outdir)})
    tgt_wf = FakeWorkflow("nf-core/epitopeprediction", "dev", {})
    ex = ConnectorExecutor(cache_root=tmp_path / "cache", transition_id="e01")
    with pytest.raises(ValueError, match="required.*metadata"):
        ex.execute(d, use, src_wf, tgt_wf)
