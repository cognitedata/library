import { Button, Dropdown, Menu, Tooltip } from "@cognite/cogs.js";
import { useEffect, useState } from "react";

import { applyTextEditForeColor } from "../../../../tools/text-tool/textEditSelection";

import { ColorPicker } from "../..";

import { HISTORY_LABELS } from "@/ornate/history/labels";
import * as S from "./elements";
import type { ControlProps } from "./types";

export const FillControl: React.FC<ControlProps> = ({ instance, nodes }) => {
  const [color, setColor] = useState(nodes[0].attrs.fill);

  useEffect(() => {
    setColor(nodes[0].attrs.fill);
  }, [nodes]);

  const renderContent = () => {
    return <S.FillControlButton style={{ background: color }} />;
  };

  const handleColorChange = (nextColor: string) => {
    applyTextEditForeColor(nextColor);
    nodes.forEach((n) => {
      n.setAttr("fill", nextColor);
      instance.updateDefaultStyleAttribute(n.id(), { fill: nextColor });
    });
    setColor(nextColor);
    instance.emitSaveEvent({ history: HISTORY_LABELS.fill });
  };

  return (
    <Dropdown
      content={
        <Menu
          onMouseDown={(e) => {
            e.preventDefault();
          }}
        >
          <ColorPicker color={color} onColorChange={handleColorChange} />
        </Menu>
      }
    >
      <Tooltip content="Fill" position="bottom">
        <Button
          type="ghost"
          aria-label="Fill color"
          onMouseDown={(e) => {
            e.preventDefault();
          }}
        >
          {renderContent()}
        </Button>
      </Tooltip>
    </Dropdown>
  );
};
