import { truthy } from "./typeUtils";

describe("typeUtils", () => {
  it("truthy narrows away falsy values", () => {
    const values = ["a", "", 0, null, undefined, false, "b"];
    expect(values.filter(truthy)).toEqual(["a", "b"]);
  });
});
