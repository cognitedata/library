import { collectLinkUsage } from "@/Blueprint/Inspector/link-usage";
import { ResourceAutoComplete } from "@/Blueprint/ResourceAutoComplete";
import { activeBlueprintAnnotationLabelsAtom } from "@/Blueprint/state";
import type { ManualLinkKind } from "@/Blueprint/utils/annotation-targets";
import type { CogniteOrnate } from "@/ornate";
import { useDismissOnEscape } from "@/utils/blocking-surfaces";
import { Button } from "@cognite/cogs.js";
import type { Asset, Timeseries } from "@cognite/sdk";
import type { Node as KonvaNode } from "konva/lib/Node";
import { useEffect, useId, useMemo, useRef } from "react";
import { useRecoilValue } from "recoil";

import { LINK_KIND_UI } from "./link-panel-model";

type LinkSearchProps = {
  ornate: CogniteOrnate | undefined;
  /** The shape the search was opened for: its sheet's resources are listed first. */
  node: KonvaNode;
  kind: ManualLinkKind;
  multiple: boolean;
  onCancel: () => void;
  onPick: (resource: Asset | Timeseries) => void;
};

/** "Link to asset" / "Link to time series": a labelled search, Cancel, and Escape to close it. */
export function LinkSearch({ ornate, node, kind, multiple, onCancel, onPick }: LinkSearchProps) {
  const ui = LINK_KIND_UI[kind];
  const inputId = `${useId()}-link-${kind}-search`;
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    ref.current?.querySelector("input")?.focus();
  }, []);

  // Escape closes the search only, before the canvas sees it (it would drop the selection).
  useDismissOnEscape(onCancel);

  // Walks every shape on the blueprint, so it runs once per open search, not per render; a stable
  // object also keeps the autocomplete's sorting memo valid.
  const annotationLabels = useRecoilValue(activeBlueprintAnnotationLabelsAtom);
  const usage = useMemo(
    () => (ornate ? collectLinkUsage(ornate, node, kind, annotationLabels) : undefined),
    [ornate, node, kind, annotationLabels]
  );

  return (
    <div ref={ref} className="flex flex-col gap-1">
      <div className="flex items-center justify-between gap-2">
        <label htmlFor={inputId} className="text-sm font-medium">
          {multiple ? ui.bulkLabel : ui.label}
        </label>
        <Button type="ghost" size="small" onClick={onCancel}>
          Cancel
        </Button>
      </div>
      <ResourceAutoComplete
        inputId={inputId}
        resourceType={ui.resourceType}
        placeholder={ui.placeholder}
        usage={usage}
        setSelectedResource={onPick}
      />
    </div>
  );
}
