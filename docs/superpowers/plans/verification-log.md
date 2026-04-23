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

## 2026-04-23 — reverse connector verified (epp → mhcquant, sample=GBM)

Test case: examples/epitopeprediction_to_mhcquant.yml
Pipelines: nf-core/epitopeprediction (custom input: sample=GBM, fasta_output=true) → nf-core/mhcquant

```
RUN 1 (fresh):
  ▶ Step 1/2 - nf-core/epitopeprediction
  ✓ Step 1/2 - nf-core/epitopeprediction: Done
  ▶ Step 2/2 - nf-core/mhcquant
  ✓ Step 2/2 - nf-core/mhcquant: Done
  All workflows completed successfully
```

epp wrote `results_epitopeprediction/epytope/GBM.fasta`; connector joined ms_samplesheet (Sample=GBM) against that FASTA, produced a samplesheet with `Fasta` pointing at `GBM.fasta`; mhcquant processed it and wrote `results_mhcquant/GBM_A.tsv`.

```
RUN 2 (--resume, no changes):
  ↩ Step 1/2 - nf-core/epitopeprediction: Skipping (already done)
  ↩ Step 2/2 - nf-core/mhcquant: Skipping (already done)
```

### Limitation surfaced: `Workflow.hash()` does NOT catch content changes in files referenced by `params`

```
RUN 3 (--resume, epp_input.csv edited in place: A*02:01 → A*03:01):
  ↩ Step 1/2 - nf-core/epitopeprediction: Skipping (already done)   ← WRONG — should have rerun
  ↩ Step 2/2 - nf-core/mhcquant: Skipping (already done)
```

Editing `epp_input.csv` (the file at `params.input: ./epp_input.csv`) did **not** invalidate epp, because `Workflow.hash()` hashes the string value `./epp_input.csv`, not the file's bytes. Nextflow's own `-resume` would catch the change if we ran it, but nf-meta's coarse skip happens before `nextflow run` is even invoked.

**Conclusion:** the cascade holds for changes entering through connector inputs (content-hashed by `ConnectorExecutor._identity_hash`). Changes to workflow-level `params.input` files escape the coarse skip. This is a known trade-off (cheap hashing of param values vs. content-hashing every referenced file). Users who want strict content-based invalidation at the workflow layer should surface their inputs through a connector's `accepts:`, or wipe `.nf-meta-cache/<workflow>/OUT.txt` before rerunning.

### Proper cascade test via connector input

```
RUN 4 (--resume, epp_input.csv restored to baseline, ms_samplesheet.tsv edited: Condition A → X):
  ↩ Step 1/2 - nf-core/epitopeprediction: Skipping (already done)   ← upstream untouched
  ▶ Step 2/2 - nf-core/mhcquant                                     ← downstream correctly invalidated
  ✓ Step 2/2 - nf-core/mhcquant: Done
  All workflows completed successfully
```

Two connector cache dirs now present (one per distinct ms_samplesheet content):
```
connector_e01_epitopeprediction_to_mhcquant_0.1.0_433dfecfd254
connector_e01_epitopeprediction_to_mhcquant_0.1.0_e42fbcbe3b68
```

The generated samplesheet correctly reflects the new `Condition: X`, and mhcquant reran against it.
