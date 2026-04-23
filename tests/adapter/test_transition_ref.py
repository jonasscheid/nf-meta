from nf_meta.engine.runner import substitute_transition_refs


def test_substitutes_single_ref():
    out = substitute_transition_refs("${e01}", {"e01": "/tmp/out.tsv"})
    assert out == "/tmp/out.tsv"


def test_leaves_unrelated_untouched():
    out = substitute_transition_refs("prefix/${e01}/suffix", {"e01": "X"})
    assert out == "prefix/X/suffix"


def test_leaves_workflow_param_refs_alone():
    out = substitute_transition_refs("${n01:params:outdir}",
                                     {"e01": "/tmp/out.tsv"})
    assert out == "${n01:params:outdir}"


def test_unknown_transition_ref_raises():
    import pytest
    with pytest.raises(KeyError, match="eXX"):
        substitute_transition_refs("${eXX}", {})
