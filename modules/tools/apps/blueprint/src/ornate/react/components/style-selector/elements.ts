import styled, { css } from "styled-components";

export const StyleSelectorWrapper = styled.div<{ $layout?: "column" | "row" }>`
  background: white;
  box-shadow: 0 4px 12px rgba(0, 0, 0, 0.15);
  width: ${({ $layout }) => ($layout === "row" ? "100%" : "220px")};
  display: ${({ $layout }) => ($layout === "row" ? "block" : "inline-block")};
  border-radius: 8px;
  border: 1px solid #e5e7eb;
  
  header {
    h4 {
      color: #6b7280;
      font-weight: 600;
      margin: 0;
      line-height: 1;
      font-size: 11px;
    }
    margin-bottom: 8px;
    text-transform: uppercase;
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 8px 12px 0;
  }
  
  .cogs-overline-2 {
    margin-bottom: 8px;
    font-size: 11px;
    color: #6b7280;
    text-transform: uppercase;
    font-weight: 600;
  }
  
  main {
    padding: ${({ $layout }) => ($layout === "row" ? "12px" : "10px")};
    display: flex;
    gap: ${({ $layout }) => ($layout === "row" ? "16px" : "14px")};
    flex-direction: ${({ $layout }) => ($layout === "row" ? "row" : "column")};
    align-items: flex-start;

    ${({ $layout }) =>
      $layout === "row"
        ? css`
            & > div {
              flex: 1;
              min-width: 0;
            }
          `
        : css`
            max-height: calc(100vh - 160px);
            overflow-x: hidden;
            overflow-y: auto;

            & > div {
              width: 100%;
              min-width: 0;
            }
          `}
  }
`;
