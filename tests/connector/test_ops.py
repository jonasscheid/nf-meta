import pytest
from nf_meta.engine.connector.ops import Join, Explode, build_op


class TestJoin:
    def test_inner_join_one_to_one(self):
        streams = {
            "hits":    [{"_stem": "S1", "_path": "/x/S1.tsv"},
                        {"_stem": "S2", "_path": "/x/S2.tsv"}],
            "meta":    [{"Sample": "S1", "alleles": "HLA-A*02:01"},
                        {"Sample": "S2", "alleles": "HLA-B*07:02"}],
        }
        op = Join(type="join", left="hits", right="meta",
                  left_on="_stem", right_on="Sample", **{"as": "joined"})
        out = op.apply(streams)
        assert len(out) == 2
        assert out[0] == {"_stem": "S1", "_path": "/x/S1.tsv",
                          "Sample": "S1", "alleles": "HLA-A*02:01"}

    def test_unmatched_left_row_raises(self):
        streams = {
            "hits": [{"_stem": "S1"}, {"_stem": "S_missing"}],
            "meta": [{"Sample": "S1", "allele": "X"}],
        }
        op = Join(type="join", left="hits", right="meta",
                  left_on="_stem", right_on="Sample", **{"as": "j"})
        with pytest.raises(ValueError, match="no matching"):
            op.apply(streams)

    def test_duplicate_right_key_raises(self):
        streams = {
            "hits": [{"_stem": "S1"}],
            "meta": [{"Sample": "S1", "a": "1"}, {"Sample": "S1", "a": "2"}],
        }
        op = Join(type="join", left="hits", right="meta",
                  left_on="_stem", right_on="Sample", **{"as": "j"})
        with pytest.raises(ValueError, match="duplicate"):
            op.apply(streams)


class TestExplode:
    def test_expands_one_row_per_value(self):
        streams = {
            "hits": [{"sample": "S1", "alleles": "A;B;C"}],
        }
        op = Explode(type="explode", source="hits", column="alleles",
                     delimiter=";", **{"as": "exploded"})
        out = op.apply(streams)
        assert len(out) == 3
        assert [r["alleles"] for r in out] == ["A", "B", "C"]
        assert all(r["sample"] == "S1" for r in out)

    def test_strips_whitespace(self):
        streams = {"hits": [{"a": "x ;  y ;z"}]}
        op = Explode(type="explode", source="hits", column="a",
                     delimiter=";", **{"as": "e"})
        out = op.apply(streams)
        assert [r["a"] for r in out] == ["x", "y", "z"]


class TestBuildOp:
    def test_join(self):
        o = build_op({"type": "join", "left": "a", "right": "b",
                      "left_on": "x", "right_on": "y", "as": "c"})
        assert isinstance(o, Join)
        assert o.as_ == "c"

    def test_explode(self):
        o = build_op({"type": "explode", "source": "a", "column": "c",
                      "delimiter": ";", "as": "b"})
        assert isinstance(o, Explode)

    def test_unknown_type_raises(self):
        with pytest.raises(ValueError, match="unknown op type"):
            build_op({"type": "magic"})
