import {
  getAppSettingsFromNode,
  getResourceViewFromAppSettings,
} from "@/Blueprint/service/app-settings.service";
import {
  type ShapeCommentResourceContext,
  getShapeCommentResourceContext,
} from "@/Blueprint/utils/shapeCommentResourceLabel";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { CogniteOrnate } from "@/ornate";
import { retrieveAsset, retrieveTimeSeries_single } from "@/utils/cdf/cdm-helpers";
import type { CogniteClient } from "@cognite/sdk";
import { useEffect, useMemo, useState } from "react";

export type UseShapeResourceDescriptionResult = {
  context: ShapeCommentResourceContext;
  /** CDF asset.description or timeseries.description when available */
  description: string | undefined;
  loading: boolean;
};

/**
 * Fetches CDF description for asset / time series anchors when the comment panel is open.
 * FILE_URL: optional mime hint from attrs only (no SDK call).
 */
export function useShapeResourceDescription(options: {
  open: boolean;
  shapeId: string | null | undefined;
  ornateShapes: unknown[] | undefined;
  ornate: CogniteOrnate | null | undefined;
  sdk: CogniteClient | null | undefined;
  /** Bumps when live Konva / export changes so attrs stay in sync (same pattern as comment resource label). */
  ornateGeneration?: number;
}): UseShapeResourceDescriptionResult {
  const { open, shapeId, ornateShapes, ornate, sdk, ornateGeneration = 0 } = options;
  const { config } = useAppConfig();
  const context = useMemo(() => {
    void ornateGeneration;
    return getShapeCommentResourceContext(shapeId, ornateShapes, ornate ?? null);
  }, [shapeId, ornateShapes, ornate, ornateGeneration]);
  const [description, setDescription] = useState<string | undefined>(undefined);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    if (!open || !shapeId || !sdk) {
      setDescription(undefined);
      setLoading(false);
      return;
    }

    const { resourceType, externalId, fileHint, instanceSpace } = context;

    if (resourceType === "file" && fileHint) {
      setDescription(`Type: ${fileHint}`);
      setLoading(false);
      return;
    }

    if (resourceType !== "asset" && resourceType !== "timeseries") {
      setDescription(undefined);
      setLoading(false);
      return;
    }

    if (!externalId?.trim()) {
      setDescription(undefined);
      setLoading(false);
      return;
    }

    let cancelled = false;
    setLoading(true);
    setDescription(undefined);

    const run = async () => {
      try {
        if (resourceType === "asset") {
          const assetView =
            getResourceViewFromAppSettings(config, "Asset") ?? getAppSettingsFromNode().Asset!;
          const instance = await retrieveAsset(
            sdk,
            externalId.trim(),
            context.instanceSpace,
            assetView
          );
          const d =
            instance?.description != null && String(instance.description).trim()
              ? String(instance.description).trim()
              : undefined;
          if (!cancelled) setDescription(d || undefined);
        } else {
          const tsView =
            getResourceViewFromAppSettings(config, "Time Series") ??
            getAppSettingsFromNode()["Time Series"]!;
          const instance = await retrieveTimeSeries_single(sdk, externalId.trim(), {
            instanceSpace,
            view: tsView,
          });
          const d =
            instance?.description != null && String(instance.description).trim()
              ? String(instance.description).trim()
              : undefined;
          if (!cancelled) setDescription(d || undefined);
        }
      } catch {
        if (!cancelled) setDescription(undefined);
      } finally {
        if (!cancelled) setLoading(false);
      }
    };

    void run();
    return () => {
      cancelled = true;
    };
  }, [open, shapeId, sdk, context, config]);

  return { context, description, loading };
}
