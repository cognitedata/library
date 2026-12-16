import { Switch } from "@cognite/cogs.js";
import type Konva from "konva";
import type { RefObject } from "react";

import { useRefreshOnSave } from "@/Blueprint/hooks/useRefreshOnSave";
import {
  nextTagUnitVisibility,
  selectionHasTag,
  setTagUnitVisibility,
  tagUnitDisabledReason,
} from "@/Blueprint/utils/tag-unit";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import type { CogniteOrnate } from "@/ornate/ornate";

type TagDisplaySectionProps = {
  instance: CogniteOrnate;
  nodes: readonly Konva.Node[];
};

/**
 * "On the tag" in Customize: how the selected time series tags read on the canvas. The one place
 * to show or hide a tag's unit (one tag or several, one undo step). It is saved with the blueprint,
 * so editors only; for a viewer, or a selection without a tag, it renders nothing.
 */
export function TagDisplaySection({ instance, nodes }: TagDisplaySectionProps) {
  useRefreshOnSave(instance);
  if (instance.readOnly || !selectionHasTag(nodes)) return null;

  const reason = tagUnitDisabledReason(instance, nodes);
  // On while any selected tag shows its unit; switching it off hides the unit on all of them.
  const showsUnit = !nextTagUnitVisibility(nodes);
  return (
    <section aria-label="On the tag" className="flex flex-col gap-1">
      <h4 className="m-0 text-xs font-semibold uppercase tracking-wide text-gray-500">
        On the tag
      </h4>
      <DisabledReasonTooltip reason={reason} alwaysRenderWrapper className="flex">
        <span className="inline-flex items-center gap-2 text-sm text-gray-900">
          <Switch
            size="small"
            name="tag-unit"
            checked={showsUnit}
            disabled={reason != null}
            aria-label="Show unit"
            onChange={(next: boolean) => setTagUnitVisibility(instance, nodes, next)}
          />
          Show unit
        </span>
      </DisabledReasonTooltip>
      <p className="m-0 text-xs text-gray-500">Saved with the blueprint, for everyone.</p>
    </section>
  );
}

type CardTagDisplaySectionProps = {
  shapeId: string;
  ornateViewerRef: RefObject<CogniteOrnate | undefined>;
};

/** The tag section for the shape a card is pinned to (nothing when it isn't a tag). */
export function CardTagDisplaySection({ shapeId, ornateViewerRef }: CardTagDisplaySectionProps) {
  const instance = ornateViewerRef.current;
  const node = instance?.getNodeById(shapeId, { silent: true }) ?? undefined;
  if (!instance || !node) return null;
  return <TagDisplaySection instance={instance} nodes={[node]} />;
}
