import { buildAttachmentChoices } from "@/Blueprint/Inspector/attachment-options";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { changeAttachment } from "@/ornate/attachment";
import type { CogniteOrnate } from "@/ornate/ornate";
import { Select } from "@cognite/cogs.js";
import type Konva from "konva";
import { useEffect, useReducer } from "react";

import { InspectorHeading } from "./InspectorHeading";

type Props = { ornate: CogniteOrnate; node: Konva.Node; canEdit: boolean };

/**
 * The select always fills the Inspector, whichever sheet is chosen: a long label truncates with an
 * ellipsis instead of the control shrinking to fit it.
 */
const SELECT_CLASS_NAME =
  "block w-full min-w-0 max-w-full [&_.cogs-select__control]:w-full [&_.cogs-select__value-container]:min-w-0 [&_.cogs-select__single-value]:truncate";

export function AttachmentSelector({ ornate, node, canEdit }: Props) {
  const [, refresh] = useReducer((revision: number) => revision + 1, 0);
  useEffect(() => {
    ornate.stage.on(ornate.SAVE_EVENT, refresh);
    return () => {
      ornate.stage.off(ornate.SAVE_EVENT, refresh);
    };
  }, [ornate]);
  const { options, current, reason } = buildAttachmentChoices(ornate, node, canEdit);
  return (
    <div className="flex w-full flex-col gap-2 px-4 py-2">
      <InspectorHeading htmlFor="inspector-attachment">Attached to</InspectorHeading>
      <div className="w-full min-w-0 [&_.cogs-tooltip__anchor-el]:block [&_.cogs-tooltip__anchor-el]:w-full [&_.cogs-tooltip__anchor-el]:min-w-0">
        <DisabledReasonTooltip reason={reason} className="block w-full min-w-0">
          <Select<string>
            inputId="inspector-attachment"
            className={SELECT_CLASS_NAME}
            aria-label="Attached to"
            disabled={!!reason}
            options={options}
            value={options.find((o) => o.value === current)}
            onChange={(option: { value: string } | null) => {
              if (!reason && option) changeAttachment(ornate, node, option.value);
            }}
          />
        </DisabledReasonTooltip>
      </div>
    </div>
  );
}
