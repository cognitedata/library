import { createMockCogniteClient } from "@/test-utils/mockClient";
import {
  ACCESS_RIGHT_VIEW,
  APP_SETTINGS_VIEW,
  BACKGROUND_FILE_VIEW,
  BLUEPRINT_APP_DATA_MODEL_VERSION,
  BLUEPRINT_COMMENT_VIEW,
  BLUEPRINT_COMMENT_VIEW_V4,
  BLUEPRINT_REPORT_VIEW,
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_RULE_OUTPUT_VIEW,
  BLUEPRINT_RULE_SET_LEGACY_VIEW,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_SPACE,
  BLUEPRINT_USER_VIEW,
  CANVAS_SHAPE_ATTRIBUTE_VIEW,
  CANVAS_SHAPE_VIEW,
  DIGITAL_BLUEPRINT_VIEW,
  SMART_TAG_VIEW,
  SUPPORTED_BLUEPRINT_APP_DATA_MODEL_VERSIONS,
} from "@/utils/cdf/blueprint-views";
import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import BlueprintDataModelService from "./blueprint-datamodel.service";

const REQUIRED_VIEWS = [
  DIGITAL_BLUEPRINT_VIEW,
  BACKGROUND_FILE_VIEW,
  CANVAS_SHAPE_VIEW,
  CANVAS_SHAPE_ATTRIBUTE_VIEW,
  SMART_TAG_VIEW,
  ACCESS_RIGHT_VIEW,
  BLUEPRINT_RULE_GROUP_VIEW,
  BLUEPRINT_RULE_OUTPUT_VIEW,
  BLUEPRINT_RULE_BINDING_VIEW,
  BLUEPRINT_RULE_GROUP_CONFIG_VIEW,
  BLUEPRINT_RULE_BUNDLE_VIEW,
  BLUEPRINT_RULE_BUNDLE_CONFIG_VIEW,
  BLUEPRINT_RULE_SET_LEGACY_VIEW,
  BLUEPRINT_RULE_VIEW,
  BLUEPRINT_USER_VIEW,
  APP_SETTINGS_VIEW,
  BLUEPRINT_REPORT_VIEW,
  BLUEPRINT_COMMENT_VIEW,
];

function viewItem(view: { space: string; externalId: string; version: string }) {
  return {
    space: view.space,
    externalId: view.externalId,
    version: view.version,
  } as unknown as import("@cognite/sdk").ViewDefinition;
}

function successClient(): CogniteClient {
  return createMockCogniteClient({
    spaces: {
      retrieve: vi.fn().mockResolvedValue({ items: [{ space: BLUEPRINT_SPACE }] }),
    } as unknown as CogniteClient["spaces"],
    views: {
      retrieve: vi.fn().mockResolvedValue({
        items: REQUIRED_VIEWS.map((view) => viewItem(view)),
      }),
    } as unknown as CogniteClient["views"],
    dataModels: {
      retrieve: vi.fn().mockResolvedValue({
        items: [
          {
            space: BLUEPRINT_SPACE,
            externalId: "BlueprintAppDataModel",
            version: BLUEPRINT_APP_DATA_MODEL_VERSION,
          },
        ],
      }),
    } as unknown as CogniteClient["dataModels"],
  });
}

describe("BlueprintDataModelService", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("validateDataModel succeeds when space, views, and data model exist", async () => {
    const client = successClient();
    const service = new BlueprintDataModelService(client);

    const result = await service.validateDataModel();

    expect(result).toEqual({ valid: true, errors: [] });
    expect(service.isDataModelValidated()).toBe(true);
    expect(client.spaces.retrieve).toHaveBeenCalledWith([BLUEPRINT_SPACE]);
    expect(client.views.retrieve).toHaveBeenCalled();
    expect(client.dataModels.retrieve).toHaveBeenCalledWith(
      SUPPORTED_BLUEPRINT_APP_DATA_MODEL_VERSIONS.map((version) => ({
        space: BLUEPRINT_SPACE,
        externalId: "BlueprintAppDataModel",
        version,
      }))
    );
  });

  it("accepts data model v8, v9 and v10", () => {
    expect([...SUPPORTED_BLUEPRINT_APP_DATA_MODEL_VERSIONS]).toEqual(["v10", "v9", "v8"]);
    expect(BLUEPRINT_APP_DATA_MODEL_VERSION).toBe("v10");
  });

  it("is valid while only v8 (with BlueprintComment v3) is deployed", async () => {
    const client = successClient();
    vi.mocked(client.dataModels.retrieve).mockResolvedValue({
      items: [{ space: BLUEPRINT_SPACE, externalId: "BlueprintAppDataModel", version: "v8" }],
    } as never);

    const result = await new BlueprintDataModelService(client).validateDataModel();

    expect(result).toEqual({ valid: true, errors: [] });
  });

  it("is valid with BlueprintComment v4 and no v3", async () => {
    const client = successClient();
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: [
        ...REQUIRED_VIEWS.filter((view) => view !== BLUEPRINT_COMMENT_VIEW),
        BLUEPRINT_COMMENT_VIEW_V4,
      ].map(viewItem),
    });

    const result = await new BlueprintDataModelService(client).validateDataModel();

    expect(result).toEqual({ valid: true, errors: [] });
  });

  it("reports missing views when no BlueprintComment version is deployed", async () => {
    const client = successClient();
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: REQUIRED_VIEWS.filter((view) => view !== BLUEPRINT_COMMENT_VIEW).map(viewItem),
    });

    const result = await new BlueprintDataModelService(client).validateDataModel();

    expect(result.errors).toContain(
      "One or more required views not found. Deploy via Cognite Toolkit."
    );
  });

  it("returns cached validation without re-calling CDF APIs", async () => {
    const client = successClient();
    const service = new BlueprintDataModelService(client);

    await service.validateDataModel();
    const second = await service.validateDataModel();

    expect(second).toEqual({ valid: true, errors: [] });
    expect(client.spaces.retrieve).toHaveBeenCalledTimes(1);
    expect(client.views.retrieve).toHaveBeenCalledTimes(1);
    expect(client.dataModels.retrieve).toHaveBeenCalledTimes(1);
  });

  it("reports missing space", async () => {
    const client = successClient();
    vi.mocked(client.spaces.retrieve).mockResolvedValue({ items: [] });

    const service = new BlueprintDataModelService(client);
    const result = await service.validateDataModel();

    expect(result.valid).toBe(false);
    expect(result.errors).toContain(
      `Space '${BLUEPRINT_SPACE}' not found. Deploy via Cognite Toolkit.`
    );
    expect(service.isDataModelValidated()).toBe(false);
  });

  it("reports missing views when retrieve returns fewer items", async () => {
    const client = successClient();
    vi.mocked(client.views.retrieve).mockResolvedValue({
      items: [viewItem(DIGITAL_BLUEPRINT_VIEW)],
    });

    const service = new BlueprintDataModelService(client);
    const result = await service.validateDataModel();

    expect(result.valid).toBe(false);
    expect(result.errors).toContain(
      "One or more required views not found. Deploy via Cognite Toolkit."
    );
  });

  it("reports missing data model registration", async () => {
    const client = successClient();
    vi.mocked(client.dataModels.retrieve).mockResolvedValue({ items: [] });

    const service = new BlueprintDataModelService(client);
    const result = await service.validateDataModel();

    expect(result.valid).toBe(false);
    expect(result.errors).toContain(
      "Data model BlueprintAppDataModel not found. Deploy via Cognite Toolkit."
    );
  });

  it("treats space retrieve failures as missing space", async () => {
    const client = successClient();
    vi.mocked(client.spaces.retrieve).mockRejectedValue(new Error("network down"));

    const service = new BlueprintDataModelService(client);
    const result = await service.validateDataModel();

    expect(result.valid).toBe(false);
    expect(result.errors).toContain(
      `Space '${BLUEPRINT_SPACE}' not found. Deploy via Cognite Toolkit.`
    );
  });

  it("validateSpace returns false when retrieve throws", async () => {
    const client = createMockCogniteClient({
      spaces: {
        retrieve: vi.fn().mockRejectedValue(new Error("forbidden")),
      } as unknown as CogniteClient["spaces"],
      views: {
        retrieve: vi.fn().mockResolvedValue({ items: REQUIRED_VIEWS.map(viewItem) }),
      } as unknown as CogniteClient["views"],
      dataModels: {
        retrieve: vi.fn().mockResolvedValue({
          items: [
            {
              space: BLUEPRINT_SPACE,
              externalId: "BlueprintAppDataModel",
              version: BLUEPRINT_APP_DATA_MODEL_VERSION,
            },
          ],
        }),
      } as unknown as CogniteClient["dataModels"],
    });

    const service = new BlueprintDataModelService(client);
    const result = await service.validateDataModel();

    expect(result.valid).toBe(false);
    expect(result.errors).toContain(
      `Space '${BLUEPRINT_SPACE}' not found. Deploy via Cognite Toolkit.`
    );
  });

  it("validateViews returns false when retrieve throws", async () => {
    const client = createMockCogniteClient({
      spaces: {
        retrieve: vi.fn().mockResolvedValue({ items: [{ space: BLUEPRINT_SPACE }] }),
      } as unknown as CogniteClient["spaces"],
      views: {
        retrieve: vi.fn().mockRejectedValue(new Error("views forbidden")),
      } as unknown as CogniteClient["views"],
      dataModels: {
        retrieve: vi.fn().mockResolvedValue({
          items: [
            {
              space: BLUEPRINT_SPACE,
              externalId: "BlueprintAppDataModel",
              version: BLUEPRINT_APP_DATA_MODEL_VERSION,
            },
          ],
        }),
      } as unknown as CogniteClient["dataModels"],
    });

    const service = new BlueprintDataModelService(client);
    const result = await service.validateDataModel();

    expect(result.valid).toBe(false);
    expect(result.errors).toContain(
      "One or more required views not found. Deploy via Cognite Toolkit."
    );
  });

  it("validateDataModelRegistration returns false when retrieve throws", async () => {
    const client = createMockCogniteClient({
      spaces: {
        retrieve: vi.fn().mockResolvedValue({ items: [{ space: BLUEPRINT_SPACE }] }),
      } as unknown as CogniteClient["spaces"],
      views: {
        retrieve: vi.fn().mockResolvedValue({ items: REQUIRED_VIEWS.map(viewItem) }),
      } as unknown as CogniteClient["views"],
      dataModels: {
        retrieve: vi.fn().mockRejectedValue(new Error("dm forbidden")),
      } as unknown as CogniteClient["dataModels"],
    });

    const service = new BlueprintDataModelService(client);
    const result = await service.validateDataModel();

    expect(result.valid).toBe(false);
    expect(result.errors).toContain(
      "Data model BlueprintAppDataModel not found. Deploy via Cognite Toolkit."
    );
  });
});
