import pytest
from nf_meta.engine.adapter.refs import (
    parse_metapipeline_refs,
    parse_adapter_refs,
    substitute_adapter_refs,
    AdapterRefContext,
)


class TestMetapipelineRefs:
    def test_workflow_param_ref(self):
        assert parse_metapipeline_refs("${n01:params:outdir}/x") == [
            ("workflow", "n01", "outdir"),
        ]

    def test_transition_ref(self):
        assert parse_metapipeline_refs("${e01}") == [("transition", "e01", None)]

    def test_mixed(self):
        result = parse_metapipeline_refs("${n01:params:outdir}/${e02}/final")
        assert result == [
            ("workflow", "n01", "outdir"),
            ("transition", "e02", None),
        ]

    def test_no_ref(self):
        assert parse_metapipeline_refs("just a literal") == []


class TestAdapterRefs:
    def test_source_ref(self):
        assert parse_adapter_refs("${source:params:outdir}") == [
            ("workflow_side", "source", "outdir"),
        ]

    def test_target_ref(self):
        assert parse_adapter_refs("${target:params:input}") == [
            ("workflow_side", "target", "input"),
        ]

    def test_self_ref(self):
        assert parse_adapter_refs("${self.metadata}") == [("self", "metadata", None)]

    def test_column_ref(self):
        assert parse_adapter_refs("${joined.Sample}") == [("column", "joined", "Sample")]


class TestSubstituteAdapterRefs:
    def test_substitutes_self_then_workflow(self):
        ctx = AdapterRefContext(
            source_params={"outdir": "/tmp/out"},
            target_params={},
            self_params={"metadata": "./meta.tsv"},
        )
        out = substitute_adapter_refs(
            "${source:params:outdir}/hits + ${self.metadata}",
            ctx,
        )
        assert out == "/tmp/out/hits + ./meta.tsv"

    def test_substitute_missing_self_raises(self):
        ctx = AdapterRefContext({}, {}, self_params={})
        with pytest.raises(KeyError, match="metadata"):
            substitute_adapter_refs("${self.metadata}", ctx)

    def test_column_refs_not_substituted(self):
        """Column refs resolve later, per-row — substitute_adapter_refs leaves them alone."""
        ctx = AdapterRefContext({}, {}, self_params={})
        out = substitute_adapter_refs("${joined.Sample}", ctx)
        assert out == "${joined.Sample}"
