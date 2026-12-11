# Canvas builder

This folder creates and fills Industrial Canvases in CDF for the RCA canvas export. It has no React or browser dependencies.

It was derived from the canvas builder in the Work Package Generator app (`modules/tools/apps/work_package_generator`) and pruned to what RCA imports. Changes here are not synced with that app.

## What RCA uses it for

`src/services/populateRcaCanvas.ts` and `src/hooks/useRcaCanvasExportViewModel.ts` call the public surface in `index.ts`:

- `createEmptyCanvas`, `resetCanvasShell`, `appendPlacedCanvasItems` write the canvas root, its items and the root filter context.
- `findCanvasesByNamePrefix`, `selectUniqueCanvasName`, `uniqueCanvasName` pick a free canvas name.
- `resolveCanvasFusionLink` builds the Fusion link to the canvas.
- `getCanvasConfig()` builds the Industrial Canvas views and spaces from the `canvas` section of the config node. Edit the node if your tenant uses different canvas spaces.

The layout code in `src/services/rcaCanvasLayout*.ts` imports card sizes from `services/canvas-layout.ts` and the canvas constants from `constants.ts`.

## Rules

- `index.test.ts` pins the public surface. Add an export only when the app imports it.
- Writes and reads go through `cdfTaskRunner` (`@/shared/utils/semaphore`).
- The `rca-troubleshooting-rca` solution tag in `utils/canvas-solution-tags.ts` is a shared node in the solution tag instance space (`solutionTag.instanceSpace` in the config node). Canvases already created with it are filtered by that id, so renaming it needs a data migration.
