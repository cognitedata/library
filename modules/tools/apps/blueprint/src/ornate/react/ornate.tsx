import { useEffect, useRef, useState } from "react";

import { CogniteOrnate } from "../ornate";
import type { OrnateShapeConfig, Shape } from "../shapes";
import type { ToolType } from "../tools";

import type { OrnateContextMenuProps } from "./components";
import { ContextMenu } from "./components";

export type CogniteOrnateProps = {
  shapes?: Shape<OrnateShapeConfig>[];
  activeTool?: ToolType;
  id?: string;
  readOnly?: boolean;
  onReady?: (instance: CogniteOrnate) => void;
  contextMenuProps?: Omit<OrnateContextMenuProps, "instance">;
};

export const Ornate = ({
  onReady,
  activeTool = "HAND",
  readOnly = false,
  id = "cognite-ornate",
  contextMenuProps,
}: CogniteOrnateProps) => {
  const ornate = useRef<CogniteOrnate | null>(null);
  const [isReady, setIsReady] = useState(false);

  useEffect(() => {
    if (ornate.current) return;
    ornate.current = new CogniteOrnate({
      container: `#${id}`,
      defaultTool: activeTool,
      readOnly,
    });

    setIsReady(true);
    if (onReady) {
      onReady(ornate.current);
    }

    return () => {
      ornate.current?.destroy();
      ornate.current = null;
      setIsReady(false);
    };
  }, []);

  useEffect(() => {
    if (ornate.current && activeTool) {
      ornate.current.setActiveTool(activeTool);
    }
  }, [activeTool]);

  useEffect(() => {
    ornate.current?.setReadOnly(readOnly);
  }, [readOnly]);

  return (
    <div
      style={{
        width: "100%",
        height: "100%",
        position: "relative",
        overflow: "hidden",
      }}
    >
      {isReady && ornate.current && <ContextMenu instance={ornate.current} {...contextMenuProps} />}
      <div id={id} style={{ width: "100%", height: "100%" }} />
    </div>
  );
};
