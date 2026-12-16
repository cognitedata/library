import { Icon, Menu } from "@cognite/cogs.js";

import { AnnotationIcon, DrawingIcon } from "./elements";
import { CANVAS_LAYERS, type CanvasLayerKey, type CanvasLayerStatus } from "./layers";

export type CanvasToggleLayerMenuProps = {
  layerStatus: CanvasLayerStatus;
  onToggleLayer: (layer: CanvasLayerKey) => void;
};

const LAYER_ICONS: Record<CanvasLayerKey, React.ReactNode> = {
  annotation: <AnnotationIcon />,
  timeseries: <Icon type="Timeseries" />,
  drawing: <DrawingIcon />,
};

const styleItem = (visible: boolean) => ({
  filter: visible ? "" : "grayscale(1)",
  opacity: visible ? 1 : 0.66,
});

/** One row per category: eye, category icon, label. */
export const ToggleMenu: React.FC<CanvasToggleLayerMenuProps> = ({
  layerStatus,
  onToggleLayer,
}) => (
  <Menu>
    {CANVAS_LAYERS.map(({ key, label }) => (
      <Menu.Item
        key={key}
        onClick={() => onToggleLayer(key)}
        style={styleItem(layerStatus[key])}
        aria-label={`${layerStatus[key] ? "Hide" : "Show"} ${label}`}
      >
        <span
          className="flex w-full flex-row items-center gap-2 whitespace-nowrap"
          data-layer-row={key}
        >
          <Icon type={layerStatus[key] ? "EyeShow" : "EyeHide"} />
          {LAYER_ICONS[key]}
          <span>{label}</span>
        </span>
      </Menu.Item>
    ))}
  </Menu>
);
