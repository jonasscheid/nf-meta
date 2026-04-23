"""
ConnectorExecutor: given an ConnectorDef + ConnectorUse + source/target workflows,
materialize the output samplesheet and return its path. Handles caching
(skip when inputs+params+definition all unchanged) and the identity hash that
makes the resume cascade work.
"""
import csv
import hashlib
import json
from pathlib import Path

from .models import ConnectorDef, ConnectorUse
from .refs import (
    ConnectorRefContext,
    substitute_connector_refs,
    substitute_column_refs,
)
from .sources import build_source
from .ops import build_op

OUT_FILE = "samplesheet.tsv"
MARKER_OK = "OK"
MARKER_ERR = "ERROR"


class ConnectorExecutor:
    def __init__(self, cache_root: Path, transition_id: str):
        self.cache_root = Path(cache_root)
        self.transition_id = transition_id

    def execute(self, defn: ConnectorDef, use: ConnectorUse, src_wf, tgt_wf) -> Path:
        self._validate_parameters(defn, use)
        ctx = ConnectorRefContext(
            source_params=dict(src_wf.params or {}),
            target_params=dict(tgt_wf.params or {}),
            self_params=use.with_,
        )

        resolved_sources = {
            name: self._substitute_dict(cfg, ctx)
            for name, cfg in defn.sources.items()
        }

        streams: dict[str, list[dict]] = {}
        for name, cfg in resolved_sources.items():
            streams[name] = list(build_source(cfg).rows())

        identity = self._identity_hash(defn, use, streams)
        cache_dir = (
            self.cache_root
            / f"connector_{self.transition_id}_{defn.id}_{defn.version}_{identity}"
        ).resolve()
        out_path = cache_dir / OUT_FILE

        if (cache_dir / MARKER_OK).exists() and out_path.exists():
            return out_path

        cache_dir.mkdir(parents=True, exist_ok=True)
        (cache_dir / MARKER_ERR).unlink(missing_ok=True)

        current = streams
        for op_cfg in defn.pipeline:
            op = build_op(op_cfg)
            current = {**current, op.as_: op.apply(current)}

        output_rows = current[defn.output_stream]
        rendered = []
        for row in output_rows:
            rendered.append({
                col: substitute_column_refs(tmpl, row, defn.output_stream)
                for col, tmpl in defn.columns.items()
            })

        with out_path.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(defn.columns), delimiter="\t")
            w.writeheader()
            w.writerows(rendered)

        (cache_dir / MARKER_OK).touch()
        return out_path

    @staticmethod
    def _validate_parameters(defn: ConnectorDef, use: ConnectorUse) -> None:
        for name, spec in defn.parameters.items():
            if spec.required and name not in use.with_:
                raise ValueError(
                    f"connector {defn.id!r}: required parameter {name!r} not "
                    f"supplied by transition's `with:` block"
                )

    @staticmethod
    def _substitute_dict(cfg: dict, ctx: ConnectorRefContext) -> dict:
        out = {}
        for k, v in cfg.items():
            if isinstance(v, str):
                out[k] = substitute_connector_refs(v, ctx)
            else:
                out[k] = v
        return out

    @staticmethod
    def _identity_hash(defn: ConnectorDef, use: ConnectorUse,
                       streams: dict[str, list[dict]]) -> str:
        h = hashlib.sha256()
        h.update(defn.id.encode())
        h.update(defn.version.encode())
        h.update(json.dumps(defn.model_dump(), sort_keys=True, default=str).encode())
        h.update(json.dumps(use.with_, sort_keys=True, default=str).encode())
        for name in sorted(streams):
            h.update(name.encode())
            h.update(b"=")
            h.update(json.dumps(streams[name], sort_keys=True,
                                default=str).encode())
        return h.hexdigest()[:12]
