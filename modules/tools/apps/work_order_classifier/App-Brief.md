---
appName: "Work Order Classifier"
externalId: "work-order-classifier"
infra: "appsApi"
customer: "Templated Flows Apps template — deployable to any CDM customer"
tier: "Tier 2: Operational support"
owner: "<deployer GitHub handle>"
maintainer: "<ootb-apps-maintainer alias>"
supportPath: "unset"
userCount: ""
businessValue: ""
milestones: ""
repoUrl: "https://github.com/cognitedata/library.git"
userRole: "Reliability engineer classifying work orders at a desk in Fusion, with an admin who configures the taxonomy and an analyst who reviews results before write-back."
currentProblem: "Industrial customers store thousands of unstructured work order descriptions in CDF. Assigning failure-mode tags by hand is slow and inconsistent."
oneSentenceStory: "As a reliability engineer, I want an AI-suggested ISO 14224 failure mode for a work order so that I can review and write it back instead of tagging it from scratch."
successCriteria: "A single work order receives an AI-suggested failure mode with reasoning in under 5 seconds, and a human confirms before write-back."
userEvidence: "Not documented in this repository."
reviewedSections:
  - appDetails
  - who
  - problem
  - tasksAndSuccess
---

# App Brief — Work Order Classifier

> **Update this brief with your own information** before certification or handover: customer, tier, owner, maintainer, support path, expected users, business value, milestones, and the user/problem/success sections below. The values shown are template defaults.

## App details

- **Customer:** Templated Flows Apps template — deployable to any CDM customer
- **Tier:** Tier 2: Operational support
- **Owner:** <deployer GitHub handle> — set by whoever deploys the app
- **Maintainer:** `<ootb-apps-maintainer alias>` — set the real maintainer alias before certification. Changing it after certification triggers re-certification.
- **Support path:** unset — set when built for a customer.
- **Expected users:**
- **Business value:**
- **Milestones:**
- **Repository:** https://github.com/cognitedata/library.git
- **App externalId:** work-order-classifier
- **Infra:** appsApi

## Who is this app for?

Reliability engineer classifying work orders at a desk in Fusion, with an admin who configures the taxonomy and an analyst who reviews results before write-back.

## What problem does this solve?

Industrial customers store thousands of unstructured work order descriptions in CDF. Assigning failure-mode tags by hand is slow and inconsistent.

## Tasks and success

**One-sentence story.** As a reliability engineer, I want an AI-suggested ISO 14224 failure mode for a work order so that I can review and write it back instead of tagging it from scratch.

**Success criteria.** A single work order receives an AI-suggested failure mode with reasoning in under 5 seconds, and a human confirms before write-back.

**User evidence.** Not documented in this repository.
