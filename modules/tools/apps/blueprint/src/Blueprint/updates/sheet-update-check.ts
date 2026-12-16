import type { CogniteOrnate } from "@/ornate/ornate";
import { useCallback, useSyncExternalStore } from "react";

export type CheckSheetForUpdates = (sheetId: string) => void;

const checks = new WeakMap<CogniteOrnate, CheckSheetForUpdates>();
const listeners = new Set<() => void>();

const notify = () => {
  for (const listener of listeners) listener();
};

const subscribe = (listener: () => void) => {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
};

/**
 * Offers "Check this sheet for updates" on the sheets of `ornate` (only an editor's blueprint
 * page does). Returns the function that withdraws it.
 */
export function provideSheetUpdateCheck(
  ornate: CogniteOrnate,
  check: CheckSheetForUpdates
): () => void {
  checks.set(ornate, check);
  notify();
  return () => {
    if (checks.get(ornate) !== check) return;
    checks.delete(ornate);
    notify();
  };
}

/** The sheet check of this canvas, or undefined when it isn't offered (viewers). */
export function useSheetUpdateCheck(
  ornate: CogniteOrnate | undefined
): CheckSheetForUpdates | undefined {
  const getSnapshot = useCallback(() => (ornate ? checks.get(ornate) : undefined), [ornate]);
  return useSyncExternalStore(subscribe, getSnapshot);
}
