import { NumberInput } from "@cognite/cogs.js";
import { useEffect, useState } from "react";

import { HISTORY_LABELS } from "@/ornate/history/labels";
import { bakeTextScale, effectiveFontSize } from "@/ornate/utils/text-resize";
import * as S from "./elements";
import type { ControlProps } from "./types";

export const TextControl: React.FC<ControlProps> = ({ instance, nodes }) => {
  const [fontSize, setFontSize] = useState(() => effectiveFontSize(nodes[0]));

  useEffect(() => {
    setFontSize(effectiveFontSize(nodes[0]));
    // A corner resize changes the font size; show the new value once it ends.
    const transformer = instance.transformer;
    const onTransformEnd = () => setFontSize(effectiveFontSize(nodes[0]));
    transformer?.on("transformend.textControl", onTransformEnd);
    return () => {
      transformer?.off("transformend.textControl", onTransformEnd);
    };
  }, [nodes, instance]);

  const handleFontChange = (nextSize: number) => {
    nodes.forEach((n) => {
      bakeTextScale(n);
      n.setAttr("fontSize", nextSize);
    });
    setFontSize(nextSize);
    instance.emitSaveEvent({ history: HISTORY_LABELS.textStyle });
  };

  // NEXT: Cog number input is terri-bad and doesn't work well. Its works for now, but should be improved
  return (
    <S.TextControlWrapper>
      <NumberInput step={4} value={fontSize} setValue={handleFontChange} min={8} max={400} />
    </S.TextControlWrapper>
  );
};
