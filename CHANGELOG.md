# Changelog

All notable changes to this project are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [v1.0.0] — 2026-12-30

First full release of the comprehensive Databricks learning resource — 30 self-contained modules covering Data Engineering, SQL, AI/ML, Governance, and GenAI, plus conceptual docs, a Kubernetes integration pattern, and Mac local-development tooling.

### Added

* Modules 01–22: medallion architecture, Auto Loader, Delta Lake advanced (MERGE, SCD2, CDF, Time Travel, OPTIMIZE/ZORDER, VACUUM, deletion vectors, Parquet/Iceberg/Avro/ORC/JSON/CSV/XML), Spark Declarative Pipelines, Unity Catalog governance, Structured Streaming, MLflow, Databricks SQL, Feature Engineering, GenAI/RAG, end-to-end ML, Jobs + DAB, system tables monitoring, notebook utilities, Delta Sharing, dashboards/alerts/Genie, Databricks Apps, Git integration, Lakeflow Connect, Lakebase, AI Platform, SLM fine-tuning (DistilGPT2 + LoRA/PEFT)
* Modules 23–30: Lakeflow Designer, Agent Development (UC functions, MCP, Supervisor Agent), AI Evaluation (MLflow Tracing, LLM judges), Cost Optimization (FinOps), Data Quality Framework, Performance Tuning, UC Advanced (ABAC, Marketplace), Disaster Recovery (DEEP CLONE, Time Travel restore)
* Conceptual docs: medallion architecture, data engineering concepts, platform overview, module domain guide, K8s integration, SLM training guide
* `k8s/` — Kubernetes orchestrator pattern (CronJob → OAuth M2M → Databricks Jobs) with Docker image, manifests, and troubleshooting guide
* `scripts/test_databricks_connect.py` and `Makefile.py` — Mac (Apple Silicon) local development pipeline test via Databricks Connect
* This CHANGELOG.md

### Changed

* MLflow modules (07, 09, 11) modernised: Model Registry **aliases** (champion/challenger) replace deprecated stages; real Model Serving deployment via the MLflow Deployments SDK (previously reference-only); model signatures via `infer_signature`; automated model assessment via `mlflow.models.evaluate()`; Feature Engineering client with graceful fallback when `databricks-feature-engineering` is unavailable; online feature serving

### Verified

* **Smoke-run on Databricks serverless compute (Dec 30 2026)**: all 30 modules executed; 28 modules ran end-to-end green (every code cell), with 15 modules fixed for runtime bugs and serverless-compute restrictions and re-executed to green before release.
* Structural skips (environment-dependent, desk-checked): module 04 — SDP pipelines require a DLT pipeline runtime, not notebook execution; module 22 — SLM fine-tuning requires GPU compute. Module 06's streaming cells were verified via a full real-notebook run.

### Fixed (smoke run)

* `02` Auto Loader schema-hint guidance and `availableNow` foreachBatch+MERGE idempotency; `03` Change Data Feed enabled at table creation, missing `import random`, VACUUM retention-check ordering with a default-retention fallback
* `05` RLS function now `CREATE OR REPLACE`; audit query reads `response.status_code`; `08` `AI_FORECAST` takes a `TABLE()` relation with a preview-disabled fallback; `10`, `11`, `12`, `19`, `20` idempotency and API-response guards
* `13` `system.query.history` uses real columns; lakeflow queries rewritten onto `system.lakeflow.job_run_timeline` joined to SCD2 `jobs` for job names; job-failure alert example corrected; `14` `dbutils.fs.put`/widget fixes; `15` Delta Sharing SDK usage with a `PermissionDenied` fallback
* `21` UC model registration from the best run with `infer_signature`; `createDataFrame` rows built in schema order; `27` constraint inspection via `SHOW TBLPROPERTIES`; `28` guarded pinned Spark confs, serverless-safe caching (`cacheTable`/`persist`), caching demo joins `customers` for segment, Photon conf introspection guard

### Notes

* Module 10 (GenAI/RAG) is illustrative: embeddings are simulated and Vector Search / LLM serving steps are shown as configuration rather than executed, because they require provisioned endpoints and quota.
* Notebooks are provided in Databricks source format (`.py`). `Makefile.py` and `k8s/Dockerfile.py` must be renamed locally (workspace files require extensions) — see README.

## [v0.1.0] — 2026

Initial tag: core modules 01–22.
