# Product Requirements Document — Work Order Classifier

## Overview

The Work Order Classifier is a Flows application that uses a Cognite AI agent to automatically classify work orders into failure modes according to the ISO 14224 maintenance taxonomy. It reads work order data directly from Cognite Data Fusion (CDF) and writes classification results back — no custom data model required.

---

## Customer

Asset-heavy industrial customers (oil & gas, energy, manufacturing) who manage maintenance workflows in CDF and want to reduce the manual effort of categorising work orders for reliability engineering and RCA (Root Cause Analysis) workflows. The app is deployable to any CDF project that has work orders in a data model.

---

## Users

| Role | Needs |
|------|-------|
| **Reliability Engineer** | Quickly classify batches of work orders; export evaluation sets to measure AI accuracy |
| **Data/App Admin** | Configure the data model space, asset classes, failure mode taxonomy, and the helper agent's model and runtime |
| **Operations Analyst** | Look up individual work orders and review AI classification results before writing back |

---

## Problem Statement

Industrial customers store thousands of unstructured work order descriptions in CDF. Manually assigning failure mode tags is slow and inconsistent. This app provides a supervised AI classification loop: fetch → classify → review → write back, while giving admins full control over the taxonomy.

---

## User Stories

1. **As a reliability engineer**, I can paste or look up a work order and get an AI-suggested failure mode with reasoning.
2. **As a reliability engineer**, I can fetch the last N work orders filtered by asset class and classify them one at a time.
3. **As an analyst**, I can review the suggested failure mode and the agent's reasoning before writing it back to CDF.
4. **As an admin**, I can manage asset classes and failure modes through the Configuration page without editing JSON.
5. **As an admin**, I can save a shared configuration to CDF so all users get the same taxonomy and data model settings.
6. **As an engineer**, I can export an evaluation YAML file to test agent accuracy offline.

---

## Key Features

- **Three input modes**: manual text, lookup by ID, and recent work orders batch
- **AI classification** via Cognite Agents API (single request and response, no streaming)
- **Write-back** of classification result to a configurable CDF property
- **Virtualised table** for handling large result sets without performance degradation
- **Configuration page**: manage data model space, view/version, asset classes, failure modes, and query fields, and share them through CDF Files
- **Admin agent control**: view the deployed agent and update its model and runtime
- **Eval set export** (YAML) for agent benchmarking
- **Toolkit module**: deploys the config node (agent defaults, generic ISO 14224-based sample taxonomy, limits) and the helper agent
- **Dark/light mode**

---

## Non-Goals

- Does not provide a custom CDF data model (works with CogniteCore `cdf_cdm/CogniteCore/v1` by default)
- Does not train or fine-tune the AI model
- Does not support bulk write-back of multiple work orders in a single action (by design — requires per-item review)
- Does not return a confidence score
- Does not create or delete the AI agent. The Toolkit module owns it
- Does not ship a finished customer taxonomy. The sample is a generic starting template

---

## Technical Constraints

- Runs as a Flows app inside Cognite Fusion
- All CDF access runs in the browser with the signed-in user's Fusion session (Cognite JS SDK and REST calls), with no service account in the browser
- AI classification via Cognite Agents API (single request and response)
- Work order data via DMS Instances Query API (cursor-paginated, not list — scales to large spaces)
- No custom backend; all logic runs client-side

---

## Success Metrics

- 80% minimum statement, branch, function, and line coverage, enforced by the Vitest thresholds (`npm run test:coverage`)
