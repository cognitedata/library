import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import { instanceKey, readViewValuesBulk } from "./read-values";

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

describe("readViewValuesBulk", () => {
  it("reads once per view and space, skipping blanks/duplicates, and returns empty for missing views", async () => {
    const retrieveMock = vi.fn(async (call: Call) => ({
      items:
        call.sources[0].source.externalId === "CogniteAsset"
          ? call.items.map((i) => node(i.space, i.externalId))
          : [],
    }));
    const client = {
      instances: { retrieve: retrieveMock, query: vi.fn() },
    } as unknown as CogniteClient;

    const out = await readViewValuesBulk(
      client,
      [VIEW_A, VIEW_A, VIEW_B],
      [
        { space: "s1", externalId: "a" },
        { space: "s1", externalId: "a" },
        { space: "s2", externalId: "b" },
        { space: "", externalId: "skip" },
      ]
    );
    expect(out.get(KEY_A)?.get(instanceKey({ space: "s1", externalId: "a" }))).toEqual({
      name: "a",
    });
    expect(out.get(KEY_A)?.get(instanceKey({ space: "s2", externalId: "b" }))).toEqual({
      name: "b",
    });
    expect(out.get(KEY_B)?.size).toBe(0);
  });

  it("makes no calls without instances", async () => {
    const retrieveMock = vi.fn();
    const client = {
      instances: { retrieve: retrieveMock, query: vi.fn() },
    } as unknown as CogniteClient;
    const out = await readViewValuesBulk(client, [VIEW_A], []);
    expect(retrieveMock).not.toHaveBeenCalled();
    expect(out.get(KEY_A)?.size).toBe(0);
  });
});
