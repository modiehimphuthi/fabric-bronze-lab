# Fabric Bronze Lakehouse: ingesting four source types

A hands-on project that builds a **bronze lakehouse** in Microsoft Fabric for a made-up insurer. It ingests four kinds of source with four different tools, loads them safely so that a rerun never creates duplicates, and orchestrates everything from one master pipeline.

All data in this repo is **synthetic**. There is no real customer or company data.

> Status: part 1 of 2. Part 2 (large files, damaged files and how to fix them) is in progress and will be added here.

## Architecture

```mermaid
flowchart LR
    A[Branches CSV] --> B[Dataflow Gen2]
    C[Daily policy CSVs on GitHub] --> D[Pipeline: ForEach + Copy data]
    D --> E[Notebook: PySpark loader]
    F[Claims JSON] --> G[Notebook: PySpark loader]
    H[Claim events CSV] --> I[Eventhouse: KQL database]
    B --> L[(lh_bronze lakehouse)]
    E --> L
    G --> L
    I -->|OneLake availability + table shortcut| L
    M[pl_master pipeline] -.-> B
    M -.-> D
    M -.-> G
```

## What it covers

| Source | Tool | Bronze table | Why this tool |
| --- | --- | --- | --- |
| Branches, a full list each time | Dataflow Gen2 (Replace) | `bronze_branches` | Low-code, and a full snapshot is safe to replace |
| Policies, new rows each day | Pipeline (ForEach + Copy data) and a PySpark notebook (Append) | `bronze_policies` | Copy moves the files unchanged, Spark loads them |
| Claims, nested JSON | PySpark notebook | `bronze_claims` | Custom reading of nested data (`multiline`) |
| Claim status events | Eventhouse (KQL) with a OneLake shortcut | `bronze_claim_events` | Event data queried with KQL, shared with the lakehouse without copying |

## How the loaders behave

- **Idempotent:** every file is recorded in a `load_log` table, and a file that has already loaded successfully is skipped, so rerunning gives the same result.
- **Audit columns:** each bronze row carries `_source_file` and `_ingested_at`.
- **Bronze keeps data as it arrived:** nested JSON stays nested, and stray spaces and duplicate rows are kept for the silver layer to deal with.
- **One entry point:** `pl_master` runs the policies pipeline, the branches dataflow and the claims notebook, and an If condition on failure ends the run in a failed state.
- **Parameters:** the list of files comes from one pipeline parameter, passed from the master to the child pipeline.

## Results

| Table | Rows |
| --- | --- |
| `bronze_branches` | 10 |
| `bronze_policies` | 251 |
| `bronze_claims` | 45 |
| `bronze_claim_events` | 103 |

A second run of the whole pipeline added no rows and no new log lines.

## What I learned

- Dataflow Gen2 shows only tables through the Lakehouse connector. Raw files in `Files` need the Azure Data Lake Storage Gen2 connector with the OneLake URL.
- Replace or Append depends on whether a file is a full snapshot or only new rows.
- A green pipeline run does not prove data loaded. Check row counts and the log.
- Several arrows into one pipeline activity are combined with AND, so "any failure" needs an If condition.
- A parameter typed into an Invoke pipeline activity is a static copy. Pass it from the parent pipeline instead.
- Always attach a default lakehouse to a notebook before using short table names.

## Repository layout

```text
.
├── README.md
├── policies_2026120X.csv    sample policy files, kept at the root because the pipeline downloads them by raw URL
├── notebooks/               exported PySpark notebooks
└── images/                  screenshots of the pipeline run and the load log
```

## Next

- Part 2: very large files, schema drift, wrong encodings, truncated and duplicate deliveries, and the loader changes that handle them.
- A silver layer that flattens the claims and cleans the policies.
