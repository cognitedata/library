/**
 * Card dimensions and column layout entries for industrial canvas items.
 */

import type { CanvasItem } from '../types';

export const ROW_GAP = 40;
export const CARD_WIDTH = 600;
export const CARD_HEIGHT = 400;
export const NOTIFICATION_CARD_HEIGHT = 600;
export const WORK_ORDER_CARD_HEIGHT = 600;

export interface ColumnLayoutEntry {
  columnIndex: number;
  item: CanvasItem;
}
