import styled from "styled-components";

import { LAYERS } from "@/utils/layers";

export const PageWrapper = styled.div`
  width: 100%;
  min-width: 0;
  height: 100%;
  display: flex;
  flex-direction: column;
  position: relative;
  overflow: hidden;
  background-color: #f8f9fa;
  font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
`;

/** Download / Share / Save — anchored to the canvas column (not the sidebar). */
export const CanvasTopRight = styled.div`
  position: absolute;
  top: 12px;
  right: 16px;
  display: flex;
  gap: 8px;
  z-index: ${LAYERS.canvasChrome};
  pointer-events: none;

  & > * {
    pointer-events: auto;
  }
`;

export const FullScreenOverlay = styled.div`
  position: fixed;
  left: 0;
  top: 0;
  width: 100vw;
  height: 100vh;
  background: rgba(0, 0, 0, 0.75);
  z-index: ${LAYERS.overlay};
  display: flex;
  justify-content: center;
  align-items: center;
  color: white;
`;
