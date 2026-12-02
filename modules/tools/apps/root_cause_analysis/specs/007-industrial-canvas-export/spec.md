# Spec 007 — Industrial Canvas Export

**Status:** Done

## Goal

Export an RCA investigation to a CDF Industrial Canvas:

1. **Incident summary** — problem-description sticky (when present), intake notification (when present), and primary asset card at the top of the canvas.
2. **5-whys pathways** — LLM extracts rows from RCA markdown; resolver places FDM evidence cards and yellow stickies for present vs missing data. Each hypothesis row is wrapped in a rectangle box.
3. **Notification timeline** — horizontal notification cards between pathways and the asset section (oldest → newest).
4. **Primary asset section** — asset/equipment boxes with linked files and time series below the pathways.

## Scope (v1)

- Operational views and display mappings come from the `RCAConfig` node (`inst_rca_app_config` / `rca_config`) via `src/services/cdfViews.ts` (shipped default: `CogniteAsset`, `CogniteFile`, `CogniteTimeSeries` in `cdf_cdm`; `CogniteNotification` and `CogniteMaintenanceOrder` in `cdf_idm`). In the shipped Cognite Core mapping, equipment-like related items use `CogniteAsset` with logical type `equipment`.
- Evidence from `investigationEvidenceCache` (`ParsedEvidence`).
- Notifications and work orders populated from the evidence cache in `buildInvestigationRcaCatalog` (no separate export-time notification fetch).
- Canvas shell + population via vendored `src/canvas-builder/` and `populateRcaCanvas` pipeline.
- UI on **Report Generation**: **Create Industrial Canvas** + name-conflict dialog + Fusion link.

## Out of scope

- LIMS, impact incidents (empty catalog sections; layout code may be present but skipped). When LIMS is added, see [LIMS (non-registry, deferred)](../004-data-retrieval/spec.md#lims-non-registry-deferred) — `limsResults` must be tagged with `EnrichedInstance.sourceSamplePoint` after enrichment (not set by `fetchInstanceDetails`).
- Equipment-tag / FLOC hierarchy parity for domain models that make that distinction (CDM uses `functionalLocation` type for assets).
- Embedded canvas viewer in-app.

## Key files

| Area | Path |
|------|------|
| Export UI | `src/pages/ReportGeneration.tsx` |
| View model | `src/hooks/useRcaCanvasExportViewModel.ts` |
| Conflict dialog | `src/components/rca/CanvasNameConflictDialog.tsx` |
| Orchestration | `src/services/populateRcaCanvas.ts` |
| Layout LLM / geometry | `src/services/rcaCanvasLayout*.ts` |
| Timeline | `src/services/rcaCanvasNotificationTimeline.ts` |
| Starting point | `src/services/rcaCanvasStartingPointSection.ts` |
| Asset section | `src/services/rcaCanvasPrimarySection.ts` |
| Catalog | `src/services/rcaDataCatalog.ts` (`buildInvestigationRcaCatalog`) |
| View config | `data_modeling/rca_config.Node.yaml` + `src/services/cdfViews.ts` (`getNotificationView`, `getWorkOrderView`) |
| Canvas DMS writes | `src/canvas-builder/` |

## Configuration

Swap notification or work-order views and `viewMappings` on the `RCAConfig` node (`data_modeling/rca_config.Node.yaml` and `default.config.yaml`) for customer data models. Shipped default: `cdf_idm` / `CogniteProcessIndustries` / `v1` for `CogniteNotification` and `CogniteMaintenanceOrder` (work orders bucket). `CogniteNotification.asset` is a single direct relation; `CogniteMaintenanceOrder.assets` is a list direct relation (filter with `containsAny`).

## Agent deployment

Deploy updated `agent_rca_data_retrieval` and `agent_rca_analysis` agents via Cognite Toolkit (`cdf deploy`) so notification and work-order views are in agent query scope.
