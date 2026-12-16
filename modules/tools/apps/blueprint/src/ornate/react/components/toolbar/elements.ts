import { LAYERS } from "@/utils/layers";
import styled from "styled-components";

export const WorkSpaceToolsWrapper = styled.div`
  display: flex;
  flex-direction: column;
  justify-content: center;
  align-items: center;
  padding: 4px;
  position: fixed;
  left: calc(var(--blueprint-sidebar-width, 280px) + 8px);
  bottom: 24px;
  background: #ffffff;
  box-shadow: 0 4px 12px rgba(0, 0, 0, 0.1), 0 1px 3px rgba(0, 0, 0, 0.08);
  border-radius: 8px;
  z-index: ${LAYERS.canvasChrome};
  border: 1px solid #e5e7eb;

  &.expanded {
    /* prior offset was +60px from default dock position */
    left: calc(var(--blueprint-sidebar-width, 280px) + 8px + 60px);
  }

  &.disabled {
    opacity: 0.5;
    pointer-events: none;
  }
`;

export const ToolboxSeparator = styled.div`
  background: #e5e7eb;
  display: block;
  margin: 6px 4px;
  height: 1px;
  overflow: hidden;
  width: calc(100% - 8px);
`;

export const SecondaryToolbar = styled.div`
  position: absolute;
  left: calc(100% + 12px);
  bottom: 0;
  background: #ffffff;
  border-radius: 8px;
  box-shadow: 0 4px 12px rgba(0, 0, 0, 0.1);
  border: 1px solid #e5e7eb;
  padding: 4px;
  overflow: visible;
  max-height: calc(100vh - 48px);
  display: flex;
  flex-direction: column;
  justify-content: flex-end;
`;
