import { LAYERS } from "@/utils/layers";
import styled from "styled-components";

export const ContextMenuWrapper = styled.div`
  position: absolute;
  z-index: ${LAYERS.canvasChrome};
  background: #fff;
  border-radius: 4px;
  display: flex;
  flex-direction: row;
  justify-content: center;
  align-items: center;
  flex-wrap: nowrap;
  box-shadow: var(--cogs-z-4);
  gap: 0;

  .cogs-btn {
    border-left: 1px solid rgba(0, 0, 0, 0.1);
    border-radius: 0;
    flex-shrink: 0;
    &:first-of-type {
      border-left: none;
    }
  }
`;

/** Separates the fixed icon slots from a selection's own controls (a sheet's page and Split). */
export const ContextMenuDivider = styled.span`
  align-self: stretch;
  width: 1px;
  margin: 4px 2px;
  background: rgba(0, 0, 0, 0.15);
  flex-shrink: 0;
`;
