# L3 connector e2e verification

Test case: examples/mhcquant_to_epitopeprediction.yml
Pipelines: nf-core/mhcquant (test profile) → nf-core/epitopeprediction (mhcnuggets)

## 2026-04-23 — initial L3 verification (still adapter-named)

Three runs verified the resume cascade:
1. Fresh — both pipelines execute, predictions produced for HLA-A*02:01/B*07:02/C*07:01.
2. `--resume` no changes — both layers skip via OUT.txt + connector cache hit.
3. `--resume` after editing sample_metadata.tsv → mhcquant skips, downstream invalidated and reruns.

Negative test: initial sample_metadata.tsv had three rows but mhcquant test profile produces one merged file. Strict-join validation raised `ValueError: no matching right row for left _stem='HepG2_A'` — confirms invalid metadata fails before epitopeprediction burns compute.

## 2026-04-23 — re-verified after rename adapter→connector + parameters→accepts + ${self.X}→${accepts.X}

Cache dir naming changed from `adapter_e01_…` to `connector_e01_…`. All three scenarios re-verified end-to-end:

```
RUN 1 (fresh):
  ▶ Step 1/2 - nf-core/mhcquant
  ✓ Step 1/2 - nf-core/mhcquant: Done
  ▶ Step 2/2 - nf-core/epitopeprediction
  ✓ Step 2/2 - nf-core/epitopeprediction: Done
  All workflows completed successfully

RUN 2 (--resume, no changes):
  ↩ Step 1/2 - nf-core/mhcquant: Skipping (already done)
  ↩ Step 2/2 - nf-core/epitopeprediction: Skipping (already done)
  All workflows completed successfully

RUN 3 (--resume, sample_metadata.tsv alleles changed to HLA-A*03:01;HLA-B*08:02):
  ↩ Step 1/2 - nf-core/mhcquant: Skipping (already done)     ← upstream untouched
  ▶ Step 2/2 - nf-core/epitopeprediction                      ← downstream invalidated
  ✓ Step 2/2 - nf-core/epitopeprediction: Done
  All workflows completed successfully
```

After RUN 3, predictions/HepG2_A.tsv shows only HLA-A*03:01 and HLA-B*08:02 — confirms the connector output path changed (new identity hash from new metadata content), epitopeprediction's params.input changed via ${e01} resolution, Workflow.hash() changed, coarse-skip correctly invalidated.
