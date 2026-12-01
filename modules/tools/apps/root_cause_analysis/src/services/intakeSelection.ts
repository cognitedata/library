import type { IntakeEntrySearchResult } from '@/hooks/useIntakeEntrySearch';
import {
  getIntakeSelectionConfig,
  type CdfViewIntakeSelectionDisplay,
  type IntakeSelectionFields,
  type IntakeSelectionFormatContext,
  type IntakeSelectionKind,
} from '@/services/cdfViews';
import type { AssetSummary } from '@/types/asset';
import type { StartingPointNotification } from '@/types/startingPoint';

/** Format context for full-width intake / edit chips (description + external id lines). */
export const FULL_WIDTH_INTAKE_CHIP_CONTEXT: IntakeSelectionFormatContext = {
  fullWidth: true,
};

/** Normalized display payload for intake selection chips. */
export interface IntakeSelectionDisplay {
  kind: IntakeSelectionKind;
  label: string;
  detail: string;
  subDetail?: string;
}

function readTrimmedString(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function resolveLabel(
  fields: IntakeSelectionFields,
  displayLabelProperties: readonly string[],
): string {
  for (const key of displayLabelProperties) {
    const value = fields[key];
    const stringValue = readTrimmedString(value);
    if (stringValue) return stringValue;
    if (Array.isArray(value)) {
      const firstAlias = value.find((entry) => typeof entry === 'string' && entry.trim());
      if (typeof firstAlias === 'string') return firstAlias.trim();
    }
  }
  return fields.externalId;
}

function resolveDetail(
  config: CdfViewIntakeSelectionDisplay,
  fields: IntakeSelectionFields,
  context: IntakeSelectionFormatContext,
): string {
  const formatted = config.formatDetail?.(fields, context);
  if (formatted !== undefined) return formatted;

  if (config.detailProperty) {
    const propertyValue = readTrimmedString(fields[config.detailProperty]);
    if (propertyValue) return propertyValue;
  }

  return fields.externalId;
}

function resolveSubDetail(
  config: CdfViewIntakeSelectionDisplay,
  fields: IntakeSelectionFields,
  context: IntakeSelectionFormatContext,
): string | undefined {
  return config.formatSubDetail?.(fields, context);
}

export function buildIntakeSelectionDisplay(
  kind: IntakeSelectionKind,
  fields: IntakeSelectionFields,
  context: IntakeSelectionFormatContext = {},
): IntakeSelectionDisplay {
  const config = getIntakeSelectionConfig(kind);

  return {
    kind,
    label: resolveLabel(fields, config.displayLabelProperties),
    detail: resolveDetail(config, fields, context),
    subDetail: resolveSubDetail(config, fields, context),
  };
}

export function intakeSelectionFieldsFromNotification(
  notification: StartingPointNotification,
): IntakeSelectionFields {
  return {
    externalId: notification.externalId,
    title: notification.title,
    name: notification.title,
    description: notification.description,
  };
}

export function intakeSelectionFieldsFromAsset(
  asset: AssetSummary,
): IntakeSelectionFields {
  return {
    externalId: asset.externalId,
    name: asset.name,
    description: asset.description,
    sourceId: asset.sourceId,
  };
}

export function intakeSelectionFieldsFromSearchResult(
  result: IntakeEntrySearchResult,
): IntakeSelectionFields {
  if (result.kind === 'notification') {
    return intakeSelectionFieldsFromNotification(result.notification);
  }
  return intakeSelectionFieldsFromAsset(result.asset);
}

export function buildIntakeSelectionFromNotification(
  notification: StartingPointNotification,
  context?: IntakeSelectionFormatContext,
): IntakeSelectionDisplay {
  return buildIntakeSelectionDisplay(
    'notification',
    intakeSelectionFieldsFromNotification(notification),
    context,
  );
}

export function buildIntakeSelectionFromAsset(
  asset: AssetSummary,
  context?: IntakeSelectionFormatContext,
): IntakeSelectionDisplay {
  return buildIntakeSelectionDisplay('asset', intakeSelectionFieldsFromAsset(asset), context);
}

export function buildIntakeSelectionFromSearchResult(
  result: IntakeEntrySearchResult,
): IntakeSelectionDisplay {
  return buildIntakeSelectionDisplay(
    result.kind,
    intakeSelectionFieldsFromSearchResult(result),
  );
}
