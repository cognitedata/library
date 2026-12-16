import type { OrnateExport } from "../../ornate";

/** Name of the dashed frame shown around a text while it is edited. It is never part of a drawing. */
export const TEXT_EDIT_BORDER_NAME = "ornate-text-edit-border";

/** Older versions could save the edit frame as a shape; such leftovers are dropped on load. */
export function withoutTextEditBorders(data: OrnateExport): OrnateExport {
  return data.some((d) => d.attrs?.name === TEXT_EDIT_BORDER_NAME)
    ? data.filter((d) => d.attrs?.name !== TEXT_EDIT_BORDER_NAME)
    : data;
}
