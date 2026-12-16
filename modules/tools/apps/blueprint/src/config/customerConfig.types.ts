/**
 * CustomerConfig — deployment file references.
 *
 * `app.json` holds paths only; engineers edit content in markdown files:
 *   - `customer/vocabulary.md` — agent terminology (see file for guidance)
 *   - `customer/report-template.md` — report generation prompt (fully editable structure)
 *
 * Also in `app.json` (not this type): `dataModelSettings` view triplets per resource type
 * (`Asset`, `Time Series`, `File`). Each entry requires `space` and `externalId`.
 * `version` is optional — when omitted, the app resolves the latest deployed DMS view
 * version at startup; when set, that version is pinned. See `ResourceViewConfig` in
 * `app-settings.service.ts`.
 *
 * NOT configurable here: DMS semaphore, relation card columns, rule enable-on-load.
 */

/** Paths relative to the app package root. */
export type CustomerConfig = Readonly<{
  vocabularyFile: string;
  reportTemplateFile: string;
}>;

/** White-label default paths — paired starter files ship in `customer/`. */
export const DEFAULT_CUSTOMER_CONFIG: CustomerConfig = {
  vocabularyFile: "customer/vocabulary.md",
  reportTemplateFile: "customer/report-template.md",
};
