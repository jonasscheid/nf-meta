# nf-meta: metapipeline representation, editor, and runner

This project features a reproducible representation for meta-pipelines, featuring an interactive editor running locally in a browser, as well as a cli based validator and runner.

**This is a development/alpha version: Things can be unstable and change**


## Representation

This project proposes a representation for how metapipeline can be generalized in a in `.yml` file format.
The most important keys for a metapipeline in this format are: 
* `config_version` - which allows the representation to change over time without breaking
* `workflows` - lists the nextflow / nf-core pipeline _runs_ 
* `transitions` - describe the flow through the metapipelines
* `globals` - defines settings that apply to all workflows

More sections could follow, potentially starting with a sort of `connector` key,
where transitions or Groovy glue code is described.

```{yaml}
config_version: 0.0.1
globals:
  profile: docker
workflows:
- id: n02
  name: nf-core/rnaseq
  version: dev
  params:
    outdir: rnaseq-out
    input: fetchngs_out/samplesheet/samplesheet.csv
- id: n01
  name: nf-core/fetchngs
  version: dev
  url: https://api.github.com/repos/nf-core/fetchngs
  params:
    outdir: fetchngs_out
    input: /path/to/ids/acc_ids.csv
    nf_core_rnaseq_strandedness: true
transitions:
- id: c49f
  target: n02
  source: n01
```

This project features at it core validation logic for these sort of `.yml` representations.


To enable referencing fields form other workflows, constructs like could be made possible:
```
    # write this:
    input: ${n01:params:outdir}/samplesheet/samplesheet.csv
    # instead of this:
    input: fetchngs_out/samplesheet/samplesheet.csv
```


## Connectors

Connectors bridge pipelines whose output/input schemas don't directly line up.
An connector is a small YAML in `./connectors/<id>.yaml` describing how to read
upstream outputs, optionally join with user-provided metadata, and produce a
downstream samplesheet. Connectors are referenced by id in the metapipeline.

```yaml
# connectors/mhcquant_to_epitopeprediction.yaml
id: mhcquant_to_epitopeprediction
version: 0.1.0
requires:
  source: {name: nf-core/mhcquant, version: ">=2.7,<4.0"}
  target: {name: nf-core/epitopeprediction, version: ">=2.3,<4.0"}
accepts:
  metadata: {type: path, required: true}
sources:
  hits:        {type: file_glob, pattern: "${source:params:outdir}/*.tsv"}
  sample_meta: {type: tabular,   path: "${accepts.metadata}"}
pipeline:
  - {type: join, left: hits, right: sample_meta, left_on: _stem, right_on: Sample, as: joined}
columns:
  sample:    ${joined.Sample}
  alleles:   ${joined.alleles}
  mhc_class: ${joined.mhc_class}
  filename:  ${joined._path}
```

```yaml
# metapipeline.yml
workflows:
  - {id: n01, name: nf-core/mhcquant,         version: dev, params: {outdir: out1}}
  - {id: n02, name: nf-core/epitopeprediction, version: dev, params: {input: "${e01}", outdir: out2}}
transitions:
  - id: e01
    source: n01
    target: n02
    connector:
      use: mhcquant_to_epitopeprediction
      with:
        metadata: ./sample_metadata.tsv
```

Primitives: `file_glob` and `tabular` sources; `join` and `explode` ops.
Reference grammar: `${source:params:k}`, `${target:params:k}`, `${accepts.k}`,
`${stream.col}` inside connector YAML; `${wf:params:k}` and `${transition_id}`
inside metapipeline YAML.


## Editor

This project features a small editor which intends to ease the creation and updating
of these config files, by visualizing the config as a graph and 
offering user-firendly form for entering and validating values.

![editor](assets/nf-meta-screenshot.png)


## Metapipeline Runners

Currently:
* Python Runner: Wraps nextflow commands, exectutes in dag order

Planned:
1. [nf-cascade](https://github.com/mahesh-panchal/nf-cascade/) runner: Convert config into one nextflow daisy-chaining nextflow script
2. Seqera Platform runner:
Start and monitor locally, call and poll a Platform instance with run parameters via API to handle running Nextflow
3. Meta-Pipeline runner:
compile config into new monolithic nextflow project, that imports required workflows to achieve most efficient orchestration + graceful errors handling


## Install from PyPI

The released version of this package can be installed from the [Python Package Index](https://pypi.org/project/nf-meta/)
```
# with pip
pip install nf-meta

# with uv 
uv add nf-meta
```

## Install and run the Development Setup

Install and run the frontend
```
$ cd /src/nf_meta/editor/frontend
$ npm install
$ npm run dev
```

Run the cli in dev mode
```
NF_META_DEVMODE=1 uv run nf-meta editor [</path/to/metapipeline.yml>]
```

## Project Structure


* Engine: Config Validation, Editor Session with History and exposing API
* Runners
* Editor frontend for creating or editing a config

