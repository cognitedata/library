import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";

import {
  type ReadFailures,
  instanceKey,
  readInstanceAcrossViews,
  readViewValuesBulk,
} from "./read-values";

const VIEW_A = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
const VIEW_B = { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" };
const KEY_A = "cdf_cdm:CogniteAsset/v1";
const KEY_B = "cdf_cdm:CogniteTimeSeries/v1";

type Call = {
  sources: Array<{ source: { externalId: string } }>;
  items: Array<{ space: string; externalId: string }>;
};

function node(space: string, externalId: string, view = VIEW_A) {
  return {
    space,
    externalId,
    properties: { [view.space]: { [`${view.externalId}/${view.version}`]: { name: externalId } } },
  };
}

function clientWith(retrieve: (call: Call) => unknown, query?: (arg: unknown) => unknown) {
  const retrieveMock = vi.fn(async (call: Call) => retrieve(call));
  const queryMock = vi.fn(async (arg: unknown) => (query ? query(arg) : { items: {} }));
  const client = {
    instances: { retrieve: retrieveMock, query: queryMock },
  } as unknown as CogniteClient;
  return { client, retrieveMock, queryMock };
}

describe("readViewValuesBulk", () => {
  it("reads once per view and instance space, skipping blanks and duplicates", async () => {
    const { client, retrieveMock } = clientWith((call) => ({
      items: call.items.map((i) => node(i.space, i.externalId)),
    }));
    const out = await readViewValuesBulk(
      client,
      [VIEW_A, VIEW_A],
      [
        { space: "s1", externalId: "a" },
        { space: "s1", externalId: "a" },
        { space: "s2", externalId: "b" },
        { space: "", externalId: "skip" },
        { space: "s1", externalId: "" },
      ]
    );
    expect(retrieveMock).toHaveBeenCalledTimes(2);
    expect([...(out.get(KEY_A)?.keys() ?? [])].sort()).toEqual(
      [
        instanceKey({ space: "s1", externalId: "a" }),
        instanceKey({ space: "s2", externalId: "b" }),
      ].sort()
    );
  });

  it("keeps an entry for each view and drops nodes without that view's data", async () => {
    const { client } = clientWith((call) => ({
      items: call.sources[0].source.externalId === "CogniteAsset" ? [node("s", "a")] : [],
    }));
    const out = await readViewValuesBulk(
      client,
      [VIEW_A, VIEW_B],
      [{ space: "s", externalId: "a" }]
    );
    expect(out.get(KEY_A)?.get(instanceKey({ space: "s", externalId: "a" }))).toEqual({
      name: "a",
    });
    expect(out.get(KEY_B)?.size).toBe(0);
  });

  it("makes no calls without instances", async () => {
    const { client, retrieveMock } = clientWith(() => ({ items: [] }));
    const out = await readViewValuesBulk(client, [VIEW_A], []);
    expect(retrieveMock).not.toHaveBeenCalled();
    expect(out.get(KEY_A)?.size).toBe(0);
  });

  it("splits more than 1000 nodes of one space into chunks", async () => {
    const { client, retrieveMock } = clientWith(() => ({ items: [] }));
    const instances = Array.from({ length: 1001 }, (_, i) => ({
      space: "s",
      externalId: `n${i}`,
    }));
    await readViewValuesBulk(client, [VIEW_A], instances);
    const sizes = retrieveMock.mock.calls.map((c) => c[0].items.length).sort((a, b) => a - b);
    expect(sizes).toEqual([1, 1000]);
  });

  it("treats 400 and 422 as missing without recording a failure", async () => {
    for (const status of [400, 422]) {
      const { client } = clientWith(() => {
        throw Object.assign(new Error("bad"), { status });
      });
      const report: ReadFailures = { failedViews: new Set() };
      const out = await readViewValuesBulk(
        client,
        [VIEW_A],
        [{ space: "s", externalId: "a" }],
        report
      );
      expect(out.get(KEY_A)?.size).toBe(0);
      expect(report.failedViews.size).toBe(0);
    }
  });

  it("records other errors in the failure report, only for the failing view", async () => {
    const { client } = clientWith((call) => {
      if (call.sources[0].source.externalId === "CogniteTimeSeries") {
        throw Object.assign(new Error("boom"), { status: 500 });
      }
      return { items: [node("s", "a")] };
    });
    const report: ReadFailures = { failedViews: new Set() };
    const out = await readViewValuesBulk(
      client,
      [VIEW_A, VIEW_B],
      [{ space: "s", externalId: "a" }],
      report
    );
    expect([...report.failedViews]).toEqual([KEY_B]);
    expect(out.get(KEY_A)?.size).toBe(1);
  });

  it("does not throw on a failure without a report", async () => {
    const { client } = clientWith(() => {
      throw new Error("network");
    });
    await expect(
      readViewValuesBulk(client, [VIEW_A], [{ space: "s", externalId: "a" }])
    ).resolves.toBeInstanceOf(Map);
  });

  it("falls back to the requested space when a returned node has none", async () => {
    const { client } = clientWith(() => ({
      items: [{ externalId: "a", properties: { cdf_cdm: { "CogniteAsset/v1": { name: "x" } } } }],
    }));
    const out = await readViewValuesBulk(client, [VIEW_A], [{ space: "s", externalId: "a" }]);
    expect(out.get(KEY_A)?.has(instanceKey({ space: "s", externalId: "a" }))).toBe(true);
  });
});

describe("readInstanceAcrossViews", () => {
  const ref = { space: "s", externalId: "a" };

  it("returns nothing for a blank ref or no views", async () => {
    const { client, queryMock } = clientWith(() => ({ items: [] }));
    expect(
      (await readInstanceAcrossViews(client, { space: "", externalId: "a" }, [VIEW_A])).size
    ).toBe(0);
    expect((await readInstanceAcrossViews(client, ref, [])).size).toBe(0);
    expect(queryMock).not.toHaveBeenCalled();
  });

  it("reads the views that hold data through one query", async () => {
    const { client, queryMock } = clientWith(
      () => ({ items: [] }),
      () => ({ items: { v0: [node("s", "a", VIEW_A)], v1: [] } })
    );
    const out = await readInstanceAcrossViews(client, ref, [VIEW_A, VIEW_B]);
    expect(queryMock).toHaveBeenCalledTimes(1);
    expect([...out.keys()]).toEqual([KEY_A]);
  });

  it("queries 25 views per call", async () => {
    const views = Array.from({ length: 26 }, (_, i) => ({
      space: "sp",
      externalId: `V${i}`,
      version: "v1",
    }));
    const { client, queryMock } = clientWith(() => ({ items: [] }));
    await readInstanceAcrossViews(client, ref, views);
    expect(queryMock).toHaveBeenCalledTimes(2);
  });

  it("reads views one by one when the query fails, skipping a view that errors", async () => {
    const { client, retrieveMock } = clientWith(
      (call) => {
        if (call.sources[0].source.externalId === "CogniteTimeSeries") {
          throw Object.assign(new Error("bad view"), { status: 400 });
        }
        return { items: [node("s", "a", VIEW_A)] };
      },
      () => {
        throw Object.assign(new Error("bad"), { status: 400 });
      }
    );
    const out = await readInstanceAcrossViews(client, ref, [VIEW_A, VIEW_B]);
    expect(retrieveMock).toHaveBeenCalledTimes(2);
    expect([...out.keys()]).toEqual([KEY_A]);
  });
});
