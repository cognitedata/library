import styled from "styled-components";

export const ColorPicker = styled.div`
  display: flex;
  width: 100%;
  max-width: 240px;
  flex-direction: column;
  gap: 8px;
`;

export const Swatches = styled.div`
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 8px;
`;

export const Swatch = styled.button<{ $color: string }>`
  width: 100%;
  height: 28px;
  min-width: 0;
  padding: 0;
  border-radius: 6px;
  display: flex;
  justify-content: center;
  align-items: center;
  cursor: pointer;
  background-color: ${(props) => props.$color};
  border: 1px solid rgba(0, 0, 0, 0.12);
  transition: transform 0.15s ease, box-shadow 0.15s ease;

  .selected {
    color: white;
    stroke: white;
    stroke-width: 2px;
  }

  &.light .selected {
    color: #1f2937;
    stroke: #1f2937;
  }

  &:hover {
    transform: scale(1.06);
  }

  &[aria-pressed="true"] {
    box-shadow: 0 0 0 2px white, 0 0 0 4px var(--cogs-bg-control--primary, #4a67fb);
  }
`;
