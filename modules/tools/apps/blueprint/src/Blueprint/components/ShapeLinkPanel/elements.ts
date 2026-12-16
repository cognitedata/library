import styled from "styled-components";

/** What the selection is linked to: the icon and a left bar take the link's colour. */
export const LinkedRow = styled.div<{ $accent: string }>`
  display: flex;
  align-items: flex-start;
  gap: 8px;
  min-width: 0;
  padding: 8px 4px 8px 12px;
  border-left: 3px solid ${({ $accent }) => $accent};
  border-radius: 4px;
  background: #f9fafb;

  .link-row__icon {
    flex-shrink: 0;
    margin-top: 2px;
    color: ${({ $accent }) => $accent};
  }
`;

/**
 * Every action in the panel is one of these: a full-width, left-aligned row with an icon, the
 * same in the Inspector, the selection toolbar and the card header.
 */
export const PANEL_ACTION_CLASS =
  "flex w-full min-w-0 items-center gap-2 rounded border-0 bg-transparent px-2 py-1.5 text-left text-sm text-gray-900 hover:bg-gray-100 focus-visible:outline-2 focus-visible:outline-blue-600 disabled:text-gray-400 disabled:hover:bg-transparent";

/**
 * In the Link popup a row has the metrics of a Cogs menu row (8 px padding, 8 px gap, 14 px text),
 * so the popup reads like the More actions menu next to it. Merged over `PANEL_ACTION_CLASS`.
 */
export const PANEL_ACTION_MENU_CLASS = "p-2";

export const PANEL_ACTION_DANGER_CLASS = "text-red-700 disabled:text-gray-400";
