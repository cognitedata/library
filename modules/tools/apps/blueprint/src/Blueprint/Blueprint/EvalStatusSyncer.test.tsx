import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { useEffect, useState } from "react";
import { RecoilRoot, useRecoilValue } from "recoil";
import { describe, expect, it } from "vitest";

import { EvalStatusSyncer } from "./EvalStatusSyncer";
import { ruleEvaluationFetchingAtom, ruleEvaluationRequestedAtom } from "./state";

function StatusProbe() {
  const fetching = useRecoilValue(ruleEvaluationFetchingAtom);
  const requested = useRecoilValue(ruleEvaluationRequestedAtom);
  return (
    <div data-testid="status">
      {String(fetching)},{String(requested)}
    </div>
  );
}

function Harness({ pending }: { pending: boolean }) {
  return (
    <>
      <EvalStatusSyncer queryIsPending={pending} queryIsFetching={false} />
      <StatusProbe />
    </>
  );
}

function renderHarness(pending: boolean, initRequested = false) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <RecoilRoot
        initializeState={({ set }) => {
          if (initRequested) {
            set(ruleEvaluationRequestedAtom, true);
          }
        }}
      >
        <Harness pending={pending} />
      </RecoilRoot>
    </QueryClientProvider>
  );
}

describe("EvalStatusSyncer", () => {
  it("sets fetching atom while query is pending", () => {
    renderHarness(true);
    expect(screen.getByTestId("status")).toHaveTextContent("true,false");
  });

  it("clears requested latch after query becomes idle", async () => {
    function ToggleHarness() {
      const [pending, setPending] = useState(true);
      useEffect(() => {
        setPending(false);
      }, []);
      return <Harness pending={pending} />;
    }

    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={qc}>
        <RecoilRoot
          initializeState={({ set }) => {
            set(ruleEvaluationRequestedAtom, true);
          }}
        >
          <ToggleHarness />
        </RecoilRoot>
      </QueryClientProvider>
    );

    expect(screen.getByTestId("status")).toHaveTextContent("false,false");
  });
});
