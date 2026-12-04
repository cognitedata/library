# Product Requirements — Operations Summarizer

Product intent only. Behavior, CDF reads/writes, and constraints are in [SPEC.md](./SPEC.md); deployment and configuration are in [README.md](./README.md).

## Overview

The Operations Summarizer is an AI-assisted Fusion app that turns CDF operational metadata (assets, files, work orders, time series, equipment) into plain-language summaries for a chosen date range, keeps that history in CDF, and scores re-runs against a saved baseline so teams can check the AI stays consistent.

## Goals

- Generate a summary for any date range in a few clicks, without writing queries.
- Store and manage summary history in CDF, including optional podcasts.
- Validate consistency by re-running a saved summary and scoring the comparison.
- Let admins change prompts and agent settings on the config node, without a code change.

## Non-goals

- Replacing CDF dashboards or providing real-time monitoring.
- Summarizing time-series values; only metadata is summarized.
- Multi-project selection in one session.
- Scheduled or bulk summary generation from the UI.

## Personas

| Persona | Primary need |
| --- | --- |
| Operations analyst | Generate summaries and review history |
| Operations manager | Review test scores and trends |
| Platform admin | Deploy the module and edit prompts on the config node |
| Developer | Extend data types or deploy to new projects |

## Features

- **Summaries page** — create a summary (date range and data types), save it, download Markdown or PDF, filter, view, delete, send to Tests, and generate or play a podcast.
- **Tests page** — re-run a baseline and get two 0–100 scores (Similarity and Data Accuracy) with comparison analysis text. Save the report or export YAML. A stats bar shows totals and score tiers.

Score tiers: Excellent (90+), Good (70–89), Needs attention (below 70).

## Success criteria

- An analyst reads a summary for a typical period without using the CDF query console.
- A saved summary can be re-run as a test and yields two scores (Similarity and Data Accuracy) plus comparison analysis and a stored report.
- An admin can change prompts without a frontend deploy.
- A user without `agents:write` can still generate and review summaries once the agent exists.
