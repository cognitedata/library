import { RangeSlider } from "@cognite/cogs.js";
import styled from "styled-components";

/**
 * Geometry (all explicit so the library defaults cannot shift it): a 16px tall slider, an 8px rail
 * centred in it (top 4px), and a 16x16 border-box thumb at the top, so rail and thumb share a centre
 * line. `&&&` raises specificity above Cogs' `.cogs-v11.cogs-slider .rc-slider-*` rules.
 */
export const OpacitySlider = styled(RangeSlider)<{ $color: string }>`
  &&& {
    height: 16px;
    padding: 0;
  }
  &&& .rc-slider-track {
    display: none;
  }
  &&& .rc-slider-rail {
    height: 8px;
    top: 4px;
    background: transparent;
    &:before,
    &:after {
      content: '';
      position: absolute;
      width: 100%;
      height: 100%;
      border-radius: 4px;
      background-image: linear-gradient(
          45deg,
          var(--cogs-greyscale-grey3) 25%,
          transparent 25%
        ),
        linear-gradient(
          -45deg,
          var(--cogs-greyscale-grey3) 25%,
          transparent 25%
        ),
        linear-gradient(45deg, transparent 75%, var(--cogs-greyscale-grey3) 75%),
        linear-gradient(
          -45deg,
          transparent 75%,
          var(--cogs-greyscale-grey3) 75%
        );
      background-size: 8px 8px;
      background-position: 0 0, 0 4px, 4px -4px, -4px 0px;
    }
    &:after {
      background: linear-gradient(
        90deg,
        rgba(0, 0, 0, 0) 0%,
        ${(props) => props.$color} 100%
      );
    }
  }
  &&& .rc-slider-handle {
    box-sizing: border-box;
    width: 16px;
    height: 16px;
    top: 0;
    margin-top: 0;
    border: solid 2px ${(props) => props.$color};
  }
`;
