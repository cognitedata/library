import type { ReactNode } from "react";

export type ShapeCardHeaderActionsProps = {
  linkControl?: ReactNode;
  commentControl?: ReactNode;
  lockControl?: ReactNode;
  customizeControl?: ReactNode;
  moreControl?: ReactNode;
};

/**
 * The icon row of asset / time series card headers: Link · Comment · Lock · Customize · More, the
 * same five slots in the same order as the floating selection toolbar (`orderSelectionControls`).
 */
export function ShapeCardHeaderActions({
  linkControl,
  commentControl,
  lockControl,
  customizeControl,
  moreControl,
}: ShapeCardHeaderActionsProps) {
  return (
    <>
      {linkControl}
      {commentControl}
      {lockControl}
      {customizeControl}
      {moreControl}
    </>
  );
}
