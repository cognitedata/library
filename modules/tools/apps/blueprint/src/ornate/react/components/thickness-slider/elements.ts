import styled from "styled-components";

/** Each control sits in an equal-width cell, so the row stays evenly spaced for any option count. */
export const ThicknessSliderWrapper = styled.div<{ $disabled?: boolean }>`
  display: flex;
  align-items: center;
  width: 100%;
  opacity: ${(props) => (props.$disabled ? 0.5 : 1)};
  pointer-events: ${(props) => (props.$disabled ? "none" : "auto")};

  .cogs-btn {
    border: none;
  }
`;

export const ThicknessCell = styled.div`
  display: flex;
  flex: 1 1 0;
  min-width: 0;
  align-items: center;
  justify-content: center;
`;

export const ThicknessOption = styled.div<{
  $diameter: number;
  $isSelected: boolean;
  $color: string;
}>`
  box-sizing: border-box;
  width: ${(props) => props.$diameter}px;
  height: ${(props) => props.$diameter}px;
  flex: none;
  background: ${(props) => props.$color};
  border-radius: 100px;
  border: 2px solid white;
  box-shadow: ${(props) =>
    props.$isSelected ? "0 0 0 2px var(--cogs-bg-control--primary)" : "none"};
  cursor: pointer;
`;

export const NoOutlineOption = styled.button<{ $isSelected: boolean }>`
  display: flex;
  padding: 0;
  border: none;
  background: none;
  align-items: center;
  justify-content: center;
  border-radius: 100px;
  color: var(--cogs-text-icon--medium, grey);
  box-shadow: ${(props) =>
    props.$isSelected ? "0 0 0 2px var(--cogs-bg-control--primary)" : "none"};
  cursor: pointer;
`;
