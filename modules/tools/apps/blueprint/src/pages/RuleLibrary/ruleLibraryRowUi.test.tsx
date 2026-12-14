import type { RuleGroup } from "@/Blueprint/typings";
import { ColorSwatch, RuleRow, resolveColor } from "@/pages/RuleLibrary/ruleLibraryRowUi";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

describe("resolveColor", () => {
  it("returns empty object for undefined output", () => {
    expect(resolveColor(undefined)).toEqual({});
  });

  it("returns fill and stroke from rule output", () => {
    expect(resolveColor({ fill: "#ef4444", stroke: "#111827" })).toEqual({
      fill: "#ef4444",
      stroke: "#111827",
    });
  });
});

describe("ColorSwatch", () => {
  it("returns null when fill is absent", () => {
    const { container } = render(<ColorSwatch />);
    expect(container.firstChild).toBeNull();
  });

  it("renders swatch when fill is provided", () => {
    const { container } = render(<ColorSwatch fill="#22c55e" stroke="#14532d" />);
    expect(container.querySelector("span")).toBeTruthy();
  });
});

describe("RuleRow", () => {
  const rule: RuleGroup["rules"][number] = {
    id: "r1",
    type: "expression",
    name: "High pressure",
    expression: "pressure > 10",
    propertyBinding: [
      {
        space: "cdf_cdm",
        view: "CogniteAsset",
        version: "v1",
        property: "pressure",
        extractor: "CURRENT_VALUE",
      },
    ],
    output: { fill: "#ef4444", text: "Alert" },
  };

  it("renders indexed rule label and output text", () => {
    render(<RuleRow rule={rule} idx={0} />);
    expect(screen.getByText("1.")).toBeInTheDocument();
    expect(screen.getByText('→ "Alert"')).toBeInTheDocument();
  });
});
