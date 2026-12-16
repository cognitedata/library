import { Button, Dropdown, Tooltip } from "@cognite/cogs.js";

import { ToggleMenu } from "./ToggleMenu";
import type { CanvasLayerKey, CanvasLayerStatus } from "./layers";

export type CanvasToggleLayerButtonProps = {
  layerStatus: CanvasLayerStatus;
  onToggleLayer: (layer: CanvasLayerKey) => void;
};

/** Show/hide control; use inside ornate Toolbar `trailingSlot` so it shares the tool dock. */
export const ToggleButton: React.FC<CanvasToggleLayerButtonProps> = ({
  layerStatus,
  onToggleLayer,
}) => {
  return (
    <Dropdown
      content={<ToggleMenu layerStatus={layerStatus} onToggleLayer={onToggleLayer} />}
      placement="auto-end"
    >
      <Tooltip content="Show/hide" position="right" nowrap>
        <Button type="ghost" size="small" icon="ShowHide" aria-label="Show/hide" />
      </Tooltip>
    </Dropdown>
  );
};
