import { Button, Dropdown, Menu, Tooltip } from "@cognite/cogs.js";
import { useEffect, useState } from "react";

import { ColorPicker } from "../..";

import { HISTORY_LABELS } from "@/ornate/history/labels";
import * as S from "./elements";
import type { ControlProps } from "./types";

const ThicknessSlider = ({
  thickness,
  setThickness,
  color,
}: {
  thickness: number;
  setThickness: (next: number) => void;
  color: string;
}) => {
  const THICKNESS_OPTIONS = [8, 12, 16, 20, 24];
  const handlePlus = () => {
    setThickness(thickness + 4);
  };
  const handleMinus = () => {
    setThickness(Math.max(0, thickness - 4));
  };
  return (
    <S.ThicknessSliderWrapper>
      <Tooltip content="Thinner">
        <Button type="link" icon="Minus" size="small" onClick={handleMinus} />
      </Tooltip>
      {THICKNESS_OPTIONS.map((opt) => (
        <S.ThicknessOption
          key={opt}
          $thickness={opt}
          $isSelected={thickness === opt}
          $color={color || "grey"}
          onClick={() => {
            setThickness(opt);
          }}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              setThickness(opt);
            }
          }}
          tabIndex={0}
        />
      ))}
      <Tooltip content="Thicker">
        <Button type="link" icon="Plus" size="small" onClick={handlePlus} />
      </Tooltip>
    </S.ThicknessSliderWrapper>
  );
};

export const StrokeControl: React.FC<ControlProps> = ({ instance, nodes }) => {
  const [color, setColor] = useState(nodes[0].attrs.stroke);
  const [thickness, setThickness] = useState<number>(nodes[0].attrs.strokeWidth || 1);

  useEffect(() => {
    setColor(nodes[0].attrs.stroke);
    setThickness(nodes[0].attrs.strokeWidth);
  }, [nodes]);

  const renderContent = () => {
    return (
      <S.StrokeControlButton
        style={{
          border: `4px solid ${color}`,
          boxShadow: "0 0 0 1px rgba(0, 0, 0, .1)",
        }}
      />
    );
  };

  const handleColorChange = (nextColor: string) => {
    nodes.forEach((n) => {
      n.setAttr("stroke", nextColor);
      instance.updateDefaultStyleAttribute(n.id(), { stroke: nextColor });
    });
    setColor(nextColor);
    instance.emitSaveEvent({ history: HISTORY_LABELS.stroke });
  };

  const handleThicknessChange = (nextThickness: number) => {
    nodes.forEach((n) => {
      n.setAttr("strokeWidth", nextThickness);
    });
    setThickness(nextThickness);
    instance.emitSaveEvent({ history: HISTORY_LABELS.stroke });
  };

  return (
    <Dropdown
      content={
        <Menu>
          <ColorPicker color={color} onColorChange={handleColorChange} />
          <div style={{ padding: 8 }}>
            <ThicknessSlider
              thickness={thickness || 1}
              setThickness={handleThicknessChange}
              color={color}
            />
          </div>
        </Menu>
      }
    >
      <Tooltip content="Outline" position="bottom">
        <Button type="ghost" aria-label="Outline color and thickness">
          {renderContent()}
        </Button>
      </Tooltip>
    </Dropdown>
  );
};
