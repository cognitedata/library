# Root Cause Analysis — Product Requirements Document

**Version:** 0.1.0  
**Last updated:** December 2026  
**Platform:** Cognite Flows (embedded in Cognite Fusion)

---

## 1. Overview

**Root Cause Analysis** (Flows external id: `root-cause-analysis`) is an AI-assisted root cause analysis application for industrial equipment failures. A reliability engineer selects an asset (or starts from a maintenance notification), gathers operational evidence from Cognite Data Fusion (CDF), runs an ISO 14224-oriented AI draft analysis with a live cause-map walk, and exports findings as a printable PDF report or Industrial Canvas.

> Technical and behavioral specifications — workflow steps, AI agent contracts, Industrial Canvas export, `RCAConfig` schema, CDF touchpoints, evidence registry, and known limitations — live in [SPEC.md](SPEC.md). This document covers the *why*: users, problem, goals, scope, and success metrics.

Without this tool, engineers must manually search CDF for files, time series, notifications, and work orders; cross-reference ISO reliability taxonomies; and write RCA reports from scratch. Root Cause Analysis replaces that fragmented workflow with a guided four-step investigation that grounds AI output in curated CDF evidence.

---

## 2. Target Users

| Persona | Role | Primary need |
| --- | --- | --- |
| **Reliability engineer** | Day-to-day investigator | Start from an asset or notification, gather evidence, review AI draft RCA |
| **Maintenance planner** | Operations / planning | Understand failure context and export shareable reports |
| **CDF solution architect** | Customer deployment | Retarget views, property mappings, prompts, and agents via the Toolkit module |
| **Platform admin** | CDF / Fusion admin | Deploy the Toolkit module, grant ACLs, verify Industrial Canvas write access |

Users are expected to understand maintenance and asset domains. They do not need CDF API expertise or manual agent prompt authoring.

---

## 3. Problem Statement

A credible equipment RCA requires:

1. Confirming the correct asset and problem context
2. Finding related files, time series, notifications, work orders, and hierarchy assets
3. Framing the failure using ISO 14224 reliability taxonomy
4. Producing a structured analysis with traceable evidence citations
5. Sharing results with stakeholders outside Fusion

These steps span multiple CDF views, AI agents, and export formats. Root Cause Analysis unifies them into one Flows workflow with registry-driven evidence types, one CDF configuration node (`RCAConfig`), and two purpose-built CDF agents.

---

## 4. Goals

- Reduce time from incident intake to a first-pass RCA draft from hours to under 30 minutes
- Ground AI analysis in CDF evidence the engineer can preview, curate, and cite
- Surface ISO 14224 failure-mode and cause-map context during investigation
- Produce shareable artifacts (browser-print PDF and optional Industrial Canvas)
- Serve any CDF project from a single app bundle by reading view references, property mappings, agent IDs, limits, and LLM prompt templates from the `RCAConfig` node deployed by Cognite Toolkit

---

## 5. Non-Goals

- Real-time monitoring or live sensor dashboards (time series *values* are queried by the analysis agent and preview charts on demand)
- Embedded in-app chat panel (the Fusion Ask Atlas sidebar is used for follow-up instead)
- Server-side PDF generation (uses browser print)
- LIMS sample results in the shipped configuration (`limsSamplePoint` and `limsResult` are optional views on `RCAConfig`, omitted by default)
- Bulk or scheduled RCA runs across many assets
- Creating or editing ISO 14224 reference data in CDF (bundled static reference in the app)

---

## 6. Success Metrics

- Engineer can complete intake → equipment overview → data retrieval in under 10 minutes when CDF data is populated
- AI draft RCA includes structured 5-whys tables and clickable `cdf-source-ref` citations for curated evidence
- Printable PDF produced in one action from Report Export
- Industrial Canvas created with notification timeline and asset section when export is used
- New project onboarding achievable by following [README.md](README.md) and deploying the Toolkit module without rebuilding the app bundle

---

## 7. Glossary

| Term | Definition |
| --- | --- |
| **CDF** | Cognite Data Fusion |
| **CDM** | Cognite Core Data Model (`cdf_cdm`) |
| **IDM** | Cognite Process Industries data model (`cdf_idm`) |
| **Flows** | Cognite framework for apps embedded in Fusion |
| **RCAConfig** | Per-project configuration container, view, and node (`inst_rca_app_config` / `rca_config`) |
| **Evidence corpus** | Curated set of file, time series, notification, and work order refs after data retrieval |
| **Cause map** | ISO 14224 hierarchy navigated via `navigate_cause_map` during RCA generation |
| **cdf-source-ref** | Pseudo-URL scheme in RCA markdown linking to CDF instances for in-app preview |
| **Registry** | `DATA_RETRIEVAL_REF_RESOURCE_DEFS` driving parsing, tabs, enrichment, and RCA prompts |

---

## 8. Related Documentation

- **Application specification** (workflow, agents, canvas export, config contract, CDF touchpoints, extension points, limitations): [SPEC.md](SPEC.md)
- **Module setup, deployment, and troubleshooting:** [README.md](README.md)
- **Certification brief:** [App-Brief.md](App-Brief.md)
- **Coding conventions:** [AGENTS.md](AGENTS.md)
