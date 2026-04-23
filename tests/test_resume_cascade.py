"""
Plumbing-level verification of the L3 resume cascade.
Does NOT run Nextflow. Feeds SimplePythonRunner an existing mhcquant-shaped
outdir and drives _apply_connectors directly.

Verifies:
  1. Connector executes, produces a samplesheet, binds ${e01} to its path.
  2. Second call with identical inputs → same path, file untouched (cache hit).
  3. Changing connector params → different path → downstream Workflow.hash() changes.
"""
import csv
from pathlib import Path
import pytest

from nf_meta.engine.graph import MetaworkflowGraph
from nf_meta.engine.models import MetaworkflowConfig, Workflow, Transition
from nf_meta.engine.connector import ConnectorUse, ConnectorRegistry
from nf_meta.engine.runner import SimplePythonRunner


@pytest.fixture
def connector_dir(tmp_path, fake_mhcquant_outdir):
    """Drop a working connector YAML at tmp_path/connectors/."""
    d = tmp_path / "connectors"
    d.mkdir()
    (d / "m2e.yaml").write_text("""\
id: m2e
version: 0.1.0
requires:
  source: {name: nf-core/mhcquant, version: ">=2.7,<4.0"}
  target: {name: nf-core/epitopeprediction, version: ">=2.3,<4.0"}
parameters:
  metadata: {type: path, required: true}
sources:
  hits:
    type: file_glob
    pattern: ${source:params:outdir}/*.tsv
  meta:
    type: tabular
    path: ${self.metadata}
pipeline:
  - type: join
    left: hits
    right: meta
    left_on: _stem
    right_on: Sample
    as: joined
columns:
  sample: ${joined.Sample}
  alleles: ${joined.alleles}
  mhc_class: ${joined.mhc_class}
  filename: ${joined._path}
""")
    return d


@pytest.fixture
def metadata_tsv(tmp_path, tsv_factory):
    return tsv_factory("sample_metadata.tsv", [
        {"Sample": s, "alleles": "HLA-A*02:01", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])


def make_graph(outdir, metadata_path):
    n01 = Workflow(id="n01", name="nf-core/mhcquant", version="dev",
                   params={"outdir": str(outdir)})
    n02 = Workflow(id="n02", name="nf-core/epitopeprediction", version="dev",
                   params={"input": "${e01}", "outdir": "results_epi"})
    tr = Transition(id="e01", source="n01", target="n02",
                    connector=ConnectorUse(use="m2e",
                                       **{"with": {"metadata": str(metadata_path)}}))
    cfg = MetaworkflowConfig(
        config_version="0.0.1",
        workflows=[n01, n02],
        transitions=[tr],
    )
    return MetaworkflowGraph.from_config(cfg)


def test_connector_runs_and_binds_transition_output(
    fake_mhcquant_outdir, connector_dir, metadata_tsv, tmp_path
):
    g = make_graph(fake_mhcquant_outdir, metadata_tsv)
    reg = ConnectorRegistry.from_dir(connector_dir)
    runner = SimplePythonRunner(tempdir=tmp_path / ".nf-meta-cache",
                                connector_registry=reg)
    wf_n02 = g.get_workflow_by_id("n02")
    resolved = runner._apply_connectors(wf_n02, g)
    input_path = Path(resolved.params["input"])
    assert input_path.exists()
    rows = list(csv.DictReader(input_path.open(), delimiter="\t"))
    assert len(rows) == 3


def test_second_call_is_cache_hit(
    fake_mhcquant_outdir, connector_dir, metadata_tsv, tmp_path
):
    g = make_graph(fake_mhcquant_outdir, metadata_tsv)
    reg = ConnectorRegistry.from_dir(connector_dir)
    runner = SimplePythonRunner(tempdir=tmp_path / ".nf-meta-cache",
                                connector_registry=reg)
    wf_n02 = g.get_workflow_by_id("n02")
    r1 = runner._apply_connectors(wf_n02, g)
    path1 = Path(r1.params["input"])
    mt1 = path1.stat().st_mtime_ns
    r2 = runner._apply_connectors(wf_n02, g)
    path2 = Path(r2.params["input"])
    assert path1 == path2
    assert path2.stat().st_mtime_ns == mt1  # not rewritten


def test_change_in_with_invalidates_cache_and_downstream_hash(
    fake_mhcquant_outdir, connector_dir, tmp_path, tsv_factory
):
    meta1 = tsv_factory("m1.tsv", [
        {"Sample": s, "alleles": "HLA-A*02:01", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])
    meta2 = tsv_factory("m2.tsv", [
        {"Sample": s, "alleles": "HLA-B*07:02", "mhc_class": "I"}
        for s in ("HepG2_A_1", "HepG2_A_2", "HepG2_A_3")
    ])

    reg = ConnectorRegistry.from_dir(connector_dir)

    g1 = make_graph(fake_mhcquant_outdir, meta1)
    runner = SimplePythonRunner(tempdir=tmp_path / ".nf-meta-cache",
                                connector_registry=reg)
    r1 = runner._apply_connectors(g1.get_workflow_by_id("n02"), g1)
    h1 = r1.hash()

    g2 = make_graph(fake_mhcquant_outdir, meta2)
    r2 = runner._apply_connectors(g2.get_workflow_by_id("n02"), g2)
    h2 = r2.hash()

    assert r1.params["input"] != r2.params["input"]
    assert h1 != h2
