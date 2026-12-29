# Changelog

All notable changes to this project are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [v1.0.0] — 2026-12-29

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

### Notes

* Module 10 (GenAI/RAG) is illustrative: embeddings are simulated and Vector Search / LLM serving steps are shown as configuration rather than executed, because they require provisioned endpoints and quota.
* Notebooks are provided in Databricks source format (`.py`). `Makefile.py` and `k8s/Dockerfile.py` must be renamed locally (workspace files require extensions) — see README.

## [v0.1.0] — 2026

Initial tag: core modules 01–22.
