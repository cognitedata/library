import { describe, expect, it } from "vitest";

import { truthy } from "./types";

describe("truthy", () => {
  it("narrows away falsy values", () => {
    const values = [0, "", false, null, undefined, "ok", 3];
    expect(values.filter(truthy)).toEqual(["ok", 3]);
  });
});
