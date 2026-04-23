import pytest
from nf_meta.engine.connector.sources import FileGlob, TabularFile, build_source


class TestFileGlob:
    def test_per_file_iteration(self, fake_mhcquant_outdir):
        src = FileGlob(type="file_glob", pattern=str(fake_mhcquant_outdir / "*.tsv"))
        rows = list(src.rows())
        assert len(rows) == 3
        stems = sorted(r["_stem"] for r in rows)
        assert stems == ["HepG2_A_1", "HepG2_A_2", "HepG2_A_3"]
        for r in rows:
            assert "_path" in r
            assert r["_path"].endswith(".tsv")

    def test_empty_glob_raises(self, tmp_path):
        src = FileGlob(type="file_glob", pattern=str(tmp_path / "nothing_*.tsv"))
        with pytest.raises(ValueError, match="no files match"):
            list(src.rows())


class TestTabularFile:
    def test_reads_rows(self, tsv_factory):
        p = tsv_factory("meta.tsv", [
            {"Sample": "S1", "alleles": "HLA-A*02:01"},
            {"Sample": "S2", "alleles": "HLA-B*07:02"},
        ])
        src = TabularFile(type="tabular", path=str(p))
        rows = list(src.rows())
        assert rows == [
            {"Sample": "S1", "alleles": "HLA-A*02:01"},
            {"Sample": "S2", "alleles": "HLA-B*07:02"},
        ]

    def test_missing_file_raises(self, tmp_path):
        src = TabularFile(type="tabular", path=str(tmp_path / "nope.tsv"))
        with pytest.raises(FileNotFoundError):
            list(src.rows())


class TestBuildSource:
    def test_file_glob(self, tmp_path):
        s = build_source({"type": "file_glob", "pattern": str(tmp_path / "*.tsv")})
        assert isinstance(s, FileGlob)

    def test_tabular(self, tmp_path):
        s = build_source({"type": "tabular", "path": str(tmp_path / "x.tsv")})
        assert isinstance(s, TabularFile)

    def test_unknown_type_raises(self):
        with pytest.raises(ValueError, match="unknown source type"):
            build_source({"type": "magic", "path": "x"})
