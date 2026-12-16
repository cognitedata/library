import { describe, expect, it } from "vitest";
import { datapointValue, patchDatapointValues } from "./binding-values";
import { instanceKey } from "./read-values";

const series = { space: "sp", externalId: "ts-1" };
const reading = (value: number | string, timestamp = 1_000) => ({ value, timestamp });

describe("datapointValue", () => {
  it("gives the value or its timestamp; a missing reading stays missing", () => {
    expect(datapointValue(reading(4.2, 99), false)).toBe(4.2);
    expect(datapointValue(reading(4.2, 99), true)).toBe(99);
    expect(datapointValue(reading("", 99), false)).toBeUndefined();
    expect(datapointValue(null, false)).toBeUndefined();
  });
});

describe("patchDatapointValues", () => {
  const sources = {
    "shape-1": [
      { key: "v", series, part: "value" as const },
      { key: "t", series, part: "timestamp" as const },
    ],
  };
  const values = { "shape-1": { v: 1, t: 10, static: "x" }, "shape-2": { v: 5 } };

  it("swaps in a newer reading and keeps every other value", () => {
    const next = patchDatapointValues(
      values,
      sources,
      new Map([[instanceKey(series), reading(2, 20)]])
    );
    expect(next).toEqual({ "shape-1": { v: 2, t: 20, static: "x" }, "shape-2": { v: 5 } });
    expect(values["shape-1"].v).toBe(1);
  });

  it("returns the same object when nothing changed or the series wasn't read", () => {
    expect(
      patchDatapointValues(values, sources, new Map([[instanceKey(series), reading(1, 10)]]))
    ).toBe(values);
    expect(patchDatapointValues(values, sources, new Map())).toBe(values);
  });

  it("drops the value when the series no longer has one", () => {
    const next = patchDatapointValues(values, sources, new Map([[instanceKey(series), null]]));
    expect(next["shape-1"]).toEqual({ static: "x" });
  });
});
