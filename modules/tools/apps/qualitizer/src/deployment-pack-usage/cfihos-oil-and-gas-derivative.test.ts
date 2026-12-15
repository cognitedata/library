import { describe, expect, it } from "vitest";
import {
  CFIHOS_OIL_AND_GAS_TEMPLATE_VIEW_EXTERNAL_IDS,
  evaluateCfihosOilAndGasDerivativeFromModels,
} from "./cfihos-oil-and-gas-derivative";

const TOTAL = CFIHOS_OIL_AND_GAS_TEMPLATE_VIEW_EXTERNAL_IDS.length;

function detailFor(viewExternalIds: string[]): string {
  const result = evaluateCfihosOilAndGasDerivativeFromModels(
    [{ space: "dm_dom_oil_and_gas", externalId: "OilAndGas_DOM", viewExternalIds }],
    { minDistinctiveViewsInOneDataModel: 8 }
  );
  return result.matched[0]?.detail ?? "";
}

describe("evaluateCfihosOilAndGasDerivativeFromModels", () => {
  it("counts every template view of a current install", () => {
    expect(detailFor([...CFIHOS_OIL_AND_GAS_TEMPLATE_VIEW_EXTERNAL_IDS])).toContain(
      `${TOTAL}/${TOTAL}`
    );
  });

  it("counts the Files view of an install made before it was renamed to File", () => {
    expect(CFIHOS_OIL_AND_GAS_TEMPLATE_VIEW_EXTERNAL_IDS).toContain("File");
    const views = CFIHOS_OIL_AND_GAS_TEMPLATE_VIEW_EXTERNAL_IDS.map((id) =>
      id === "File" ? "Files" : id
    );

    expect(detailFor(views)).toContain(`${TOTAL}/${TOTAL}`);
  });
});
