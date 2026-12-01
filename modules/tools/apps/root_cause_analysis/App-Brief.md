---
appName: "Asset RCA"
externalId: "rca-troubleshooting"
infra: "appsApi"
customer: "Templated Flows Apps template — deployable to any CDM customer"
tier: "Tier 2: Operational support"
owner: "Dave Schneider <dave.schneider@cognite.com>"
maintainer: "@davidaschneider"
supportPath: "unset"
userCount: ""
businessValue: ""
milestones: ""
repoUrl: "https://github.com/cognitedata/flows-OOTB-apps.git"
userRole: "Reliability engineer at a process plant. Works at a desk in Fusion on a desktop. Investigates equipment failures by selecting an asset or maintenance notification, curating CDF evidence, and reviewing an ISO 14224-oriented AI draft before export."
currentProblem: "When investigating an equipment failure, the reliability engineer must manually search many different source systems (maintenance, operations, lab, documents, etc.) to gather evidence for an RCA. That means repeated logins, inconsistent formats, and no single place to curate findings before writing the report. Asset RCA reduces that by automatically searching CDF for the same kinds of data that engineers previously had to pull from those source systems — files, time series, notifications, work orders, and related assets — in one guided workflow."
oneSentenceStory: "As a reliability engineer, I want an AI-generated draft RCA from my problem statement and evidence so that I have a first-pass analysis to review before export."
successCriteria: "Time from failure intake to first-pass RCA draft drops from multiple hours to under 30 minutes and results in a draft report and shareable canvas."
userEvidence: "Direct user interviews have been conducted; findings are not yet documented in this repository."
reviewedSections:
  - appDetails
  - who
  - problem
  - tasksAndSuccess
---

# App Brief — Asset RCA

## App details

- **Customer:** Templated Flows Apps template — deployable to any CDM customer
- **Tier:** Tier 2: Operational support
- **Owner:** Dave Schneider <dave.schneider@cognite.com>
- **Maintainer:** @davidaschneider (confirm with the person named in CODEOWNERS)
- **Support path:** unset — set when built for a customer. See [Support and ownership](../Documentation/Support-and-Ownership.md).
- **Expected users:**
- **Business value:**
- **Milestones:**
- **Repository:** https://github.com/cognitedata/flows-OOTB-apps.git
- **App externalId:** rca-troubleshooting
- **Infra:** appsApi

## Who is this app for?

Reliability engineer at a process plant. Works at a desk in Fusion on a desktop. Investigates equipment failures by selecting an asset or maintenance notification, curating CDF evidence, and reviewing an ISO 14224-oriented AI draft before export.

## What problem does this solve?

When investigating an equipment failure, the reliability engineer must manually search many different source systems (maintenance, operations, lab, documents, etc.) to gather evidence for an RCA. That means repeated logins, inconsistent formats, and no single place to curate findings before writing the report. Asset RCA reduces that by automatically searching CDF for the same kinds of data that engineers previously had to pull from those source systems — files, time series, notifications, work orders, and related assets — in one guided workflow.

## Tasks and success

**One-sentence story.** As a reliability engineer, I want an AI-generated draft RCA from my problem statement and evidence so that I have a first-pass analysis to review before export.

**Success criteria.** Time from failure intake to first-pass RCA draft drops from multiple hours to under 30 minutes and results in a draft report and shareable canvas.

**User evidence.** Direct user interviews have been conducted; findings are not yet documented in this repository.
