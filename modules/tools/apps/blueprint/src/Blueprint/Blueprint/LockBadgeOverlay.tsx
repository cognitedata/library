import type { CogniteOrnate } from "@/ornate";
import {
  LOCK_BADGE_LABEL,
  isPointOnLockBadge,
  removeLockBadges,
  syncLockBadges,
} from "@/ornate/lock/lock-badge";
import { useEffect } from "react";
import type { MutableRefObject } from "react";

/** Fired on the stage when a document's pixels finish mounting (load, undo, re-import). */
const FILE_URL_RASTER_READY_EVENT = "fileUrlRasterReady";

export type LockBadgeOverlayProps = {
  ornateViewer: MutableRefObject<CogniteOrnate | undefined>;
  /** Documents arrive after the overlay mounts: resync once they are on the canvas. */
  isStageReady?: boolean;
  loadSessionId?: string;
};

/** Shows a lock badge on every locked document, with a "Locked" tooltip on hover. */
export function LockBadgeOverlay({
  ornateViewer,
  isStageReady = false,
  loadSessionId = "",
}: LockBadgeOverlayProps) {
  // Lock, unlock, undo, delete, load: every change that can add or remove a lock ends in a save
  // event or a document mount. Badges follow their documents by themselves.
  useEffect(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const layer = ornate.layers.main;
    const sync = () => syncLockBadges(layer);
    sync();
    ornate.stage.on(ornate.SAVE_EVENT, sync);
    ornate.stage.on(FILE_URL_RASTER_READY_EVENT, sync);
    return () => {
      ornate.stage.off(ornate.SAVE_EVENT, sync);
      ornate.stage.off(FILE_URL_RASTER_READY_EVENT, sync);
      removeLockBadges(layer);
    };
  }, [ornateViewer, isStageReady, loadSessionId]);

  // Badges don't listen to the pointer (they never block a click), so the tooltip is the canvas's.
  useEffect(() => {
    const ornate = ornateViewer.current;
    if (!ornate) return;
    const stage = ornate.stage;
    const container = stage.container();
    let titled = false;
    const setTitled = (next: boolean) => {
      if (next === titled) return;
      titled = next;
      if (next) container.setAttribute("title", LOCK_BADGE_LABEL);
      else container.removeAttribute("title");
    };
    const onMove = () => {
      const pointer = stage.getRelativePointerPosition();
      setTitled(!!pointer && isPointOnLockBadge(ornate.layers.main, pointer));
    };
    const onLeave = () => setTitled(false);
    stage.on("mousemove", onMove);
    stage.on("mouseleave", onLeave);
    return () => {
      stage.off("mousemove", onMove);
      stage.off("mouseleave", onLeave);
      setTitled(false);
    };
  }, [ornateViewer]);

  return null;
}
