import { deleteBlueprintMutationKey } from "@/Blueprint/hooks/useMutation/useDeleteBlueprintMutation";
import { deleteBlueprintPermanentlyMutationKey } from "@/Blueprint/hooks/useMutation/useDeleteBlueprintPermanentlyMutation";
import { duplicateBlueprintMutationKey } from "@/Blueprint/hooks/useMutation/useDuplicateBlueprintMutation";
import { ToastProvider } from "@/components/Toast/ToastProvider";
import { QueryClient, QueryClientProvider, useMutation } from "@tanstack/react-query";
import { act, render, screen, waitFor } from "@testing-library/react";
import { useState } from "react";
import { describe, expect, it } from "vitest";
import { BlueprintOpsProgressToasts, progressToastTitle } from "./BlueprintOpsProgressToasts";

type Deferred = { resolve: () => void; reject: (error: Error) => void };

function deferred(): { promise: Promise<void> } & Deferred {
  let resolve: () => void = () => {};
  let reject: (error: Error) => void = () => {};
  const promise = new Promise<void>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

let startDelete: (id: string, name: string, op: Promise<void>) => void;
let startPermanentDelete: (name: string, op: Promise<void>) => void;
let startDuplicate: (name: string, op: Promise<void>) => void;
let unmountCaller: () => void;

const Caller = () => {
  const del = useMutation<void, Error, { op: Promise<void>; name: string }, { name: string }>({
    mutationKey: deleteBlueprintMutationKey,
    mutationFn: ({ op }) => op,
    onMutate: ({ name }) => ({ name }),
  });
  const purge = useMutation<void, Error, { op: Promise<void>; name: string }, { name: string }>({
    mutationKey: deleteBlueprintPermanentlyMutationKey,
    mutationFn: ({ op }) => op,
    onMutate: ({ name }) => ({ name }),
  });
  const dup = useMutation<void, Error, { op: Promise<void>; name: string }>({
    mutationKey: duplicateBlueprintMutationKey,
    mutationFn: ({ op }) => op,
  });
  startDelete = (_id, name, op) => del.mutate({ op, name }, { onError: () => undefined });
  startPermanentDelete = (name, op) => purge.mutate({ op, name }, { onError: () => undefined });
  startDuplicate = (name, op) => dup.mutate({ op, name }, { onError: () => undefined });
  return null;
};

const Harness = ({ showOps = true }: { showOps?: boolean }) => {
  const [callerMounted, setCallerMounted] = useState(true);
  unmountCaller = () => setCallerMounted(false);
  return (
    <>
      {showOps ? <BlueprintOpsProgressToasts /> : null}
      {callerMounted ? <Caller /> : null}
    </>
  );
};

function renderHarness() {
  const queryClient = new QueryClient({ defaultOptions: { mutations: { retry: false } } });
  const ui = (showOps: boolean) => (
    <QueryClientProvider client={queryClient}>
      <ToastProvider>
        <Harness showOps={showOps} />
      </ToastProvider>
    </QueryClientProvider>
  );
  const view = render(ui(true));
  return { ...view, hideOps: () => view.rerender(ui(false)) };
}

describe("progressToastTitle", () => {
  it("names a single operation and counts several", () => {
    expect(progressToastTitle("Deleting", [])).toBeNull();
    expect(progressToastTitle("Deleting", ["One"])).toBe('Deleting "One"…');
    expect(progressToastTitle("Deleting", [undefined])).toBe("Deleting blueprint…");
    expect(progressToastTitle("Deleting", ["A", "A"])).toBe("Deleting 2 blueprints…");
  });
});

describe("BlueprintOpsProgressToasts", () => {
  it("shows one toast for pending deletes and hides it once they settle", async () => {
    renderHarness();
    const first = deferred();
    const second = deferred();

    act(() => startDelete("bp-1", "One", first.promise));
    expect(await screen.findByText('Deleting "One"…')).toBeTruthy();

    act(() => startDelete("bp-2", "One", second.promise));
    expect(await screen.findByText("Deleting 2 blueprints…")).toBeTruthy();
    expect(screen.queryByText('Deleting "One"…')).toBeNull();

    await act(async () => {
      first.resolve();
      await first.promise;
    });
    expect(await screen.findByText('Deleting "One"…')).toBeTruthy();

    await act(async () => {
      second.reject(new Error("boom"));
      await second.promise.catch(() => undefined);
    });
    await waitFor(() => expect(screen.queryByText(/Deleting/)).toBeNull());
  });

  it("keeps the toast after the page that started the delete unmounts", async () => {
    renderHarness();
    const op = deferred();

    act(() => startDelete("bp-1", "One", op.promise));
    expect(await screen.findByText('Deleting "One"…')).toBeTruthy();

    act(() => unmountCaller());
    expect(screen.getByText('Deleting "One"…')).toBeTruthy();

    await act(async () => {
      op.resolve();
      await op.promise;
    });
    await waitFor(() => expect(screen.queryByText('Deleting "One"…')).toBeNull());
  });

  it("shows a separate toast while a blueprint is deleted permanently", async () => {
    renderHarness();
    const op = deferred();

    act(() => startPermanentDelete("Old plant", op.promise));
    expect(await screen.findByText('Permanently deleting "Old plant"…')).toBeTruthy();

    await act(async () => {
      op.resolve();
      await op.promise;
    });
    await waitFor(() => expect(screen.queryByText(/Permanently deleting/)).toBeNull());
  });

  it("shows duplicates by name and hides its toasts when unmounted", async () => {
    const { hideOps } = renderHarness();
    const op = deferred();

    act(() => startDuplicate("Copy of Alpha", op.promise));
    expect(await screen.findByText('Duplicating "Copy of Alpha"…')).toBeTruthy();

    hideOps();
    expect(screen.queryByText('Duplicating "Copy of Alpha"…')).toBeNull();
  });
});
