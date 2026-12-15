/**
 * REGRESSION: rule-eval fetch cache must bust when app DM config loads after defaults.
 *
 * AppConfigProvider starts with getAppSettingsFromNode() (cdf_cdm views). A fetch that runs before
 * app.json enterprise views load can cache empty asset/TS bindings; without dmKey in the skip gate the
 * stale cache is reused when the React Query key changes.
 */

import {
  ruleEvalDmConfigKey,
  ruleEvalFetchCacheHit,
} from "@/Blueprint/Blueprint/useRuleGroupEvaluation";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { describe, expect, it } from "vitest";

describe("rule eval fetch cache vs app DM config", () => {
  it("does not treat cache as valid when only dm config changed", () => {
    const defaultsKey = ruleEvalDmConfigKey(getAppSettingsFromNode());
    const enterpriseKey = ruleEvalDmConfigKey({
      ...getAppSettingsFromNode(),
      Asset: { space: "sp_enterprise_read_only", externalId: "EnterpriseAsset", version: "v1" },
      "Time Series": {
        space: "sp_enterprise_read_only",
        externalId: "EnterpriseTimeSeries",
        version: "v1",
      },
    });

    expect(defaultsKey).not.toBe(enterpriseKey);
    expect(
      ruleEvalFetchCacheHit({
        hasCachedData: true,
        bindingsKeyMatch: true,
        srgSigMatch: true,
        enabledSigMatch: true,
        dmKeyMatch: false,
      })
    ).toBe(false);
  });
});
