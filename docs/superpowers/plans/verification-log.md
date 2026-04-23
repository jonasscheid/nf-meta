# L3 connector e2e verification — 2026-04-23

Test case: examples/mhcquant_to_epitopeprediction.yml
Pipelines: nf-core/mhcquant (test profile) → nf-core/epitopeprediction (mhcnuggets)

## Run 1 — fresh
```
▶ Step 1/2 - nf-core/mhcquant
✓ Step 1/2 - nf-core/mhcquant: Done
▶ Connector e01 (strict join, 1 mhcquant file → 1 metadata row → 1 samplesheet row)
▶ Step 2/2 - nf-core/epitopeprediction
✓ Step 2/2 - nf-core/epitopeprediction: Done
```
Produced predictions/HepG2_A.tsv with alleles HLA-A*02:01, HLA-B*07:02, HLA-C*07:01.

## Run 2 — `--resume`, no changes
```
↩ Step 1/2 - nf-core/mhcquant: Skipping (already done)
↩ Step 2/2 - nf-core/epitopeprediction: Skipping (already done)
```
Both layers skip. Connector cache hit implicit (same inputs+params → same output path → downstream hash unchanged).

## Run 3 — metadata edited (alleles → HLA-A*03:01;HLA-B*08:02), `--resume`
```
↩ Step 1/2 - nf-core/mhcquant: Skipping (already done)     ← upstream untouched
▶ Step 2/2 - nf-core/epitopeprediction                      ← downstream invalidated
✓ Step 2/2 - nf-core/epitopeprediction: Done
```
New predictions use HLA-A*03:01 and HLA-B*08:02 alleles. Cascade verified: metadata change → connector input fingerprint changes → connector output path changes → downstream `params.input` changes → `Workflow.hash()` changes → coarse skip correctly invalidates only the downstream.

## Negative test — join mismatch caught at validation
Initial sample_metadata.tsv had three rows (HepG2_A_1/_2/_3) but mhcquant's test profile produces one merged file (HepG2_A.tsv). Strict-join validation raised:
`ValueError: no matching right row for left _stem='HepG2_A' (available: ['HepG2_A_1', 'HepG2_A_2', 'HepG2_A_3'])`
Confirms the "force the user to provide all required information" design goal: invalid metadata fails before epitopeprediction burns compute.
