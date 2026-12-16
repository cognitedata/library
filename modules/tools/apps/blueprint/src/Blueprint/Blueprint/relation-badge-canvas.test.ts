import type { PropertyBinding, RuleOutput } from "@/Blueprint/typings";
import * as canvasRuleApply from "@/Blueprint/utils/canvas-rule-apply";
import Konva from "konva";
import { type MockInstance, afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  applyRelationFillToKonvaNode,
  cacheAllBadgeGroups,
  destroyAllRelationBadgeGroupsOnStage,
  destroyRelationBadgeForShapeNode,
  findRelationBadgeGroup,
  hitTestRelationBadgeClick,
  isLiveRelationBadgeGroup,
  isPointerOverRelationBadge,
  relationBadgeLiveForDrawId,
  renderRelationBadges,
  repositionRelationBadgeGroup,
} from "./relation-badge-canvas";

function relationBinding(): PropertyBinding {
  return {
    space: "",
    view: "",
    version: "v1",
    property: "workOrders",
    extractor: "CURRENT_VALUE",
    relationType: "reverse_direct",
    relationView: { space: "sp", externalId: "WorkOrder", version: "v1" },
    relationLinkProperty: "asset",
  };
}

function mockKonvaTextForBadgeTests(): ReturnType<typeof vi.spyOn<typeof Konva, "Text">> {
  return vi.spyOn(Konva, "Text").mockImplementation(function (config?: Konva.TextConfig) {
    const stub = new Konva.Group() as unknown as Konva.Text;
    stub.getClassName = () => "Text";
    if (config?.listening !== undefined) {
      stub.listening(config.listening);
    }
    return stub;
  });
}

function mockBadgeGroupCacheForTests(): {
  cacheSpy: MockInstance;
  clearCacheSpy: MockInstance;
} {
  const cacheSpy = vi.spyOn(Konva.Group.prototype, "cache").mockImplementation(function (
    this: Konva.Group
  ) {
    return this;
  });
  const clearCacheSpy = vi.spyOn(Konva.Group.prototype, "clearCache").mockImplementation(function (
    this: Konva.Group
  ) {
    return this;
  });
  vi.spyOn(Konva.Group.prototype, "isCached").mockReturnValue(true);
  return { cacheSpy, clearCacheSpy };
}

function badgeTestHarness(): { stage: Konva.Stage; shape: Konva.Rect } {
  const stage = new Konva.Group() as unknown as Konva.Stage;
  const parent = new Konva.Group();
  (stage as unknown as Konva.Group).add(parent);
  const shape = new Konva.Rect({
    id: "shape-1",
    width: 40,
    height: 40,
    x: 10,
    y: 10,
    coreAssetExternalId: "asset-1",
    coreAssetSpace: "space-1",
  });
  parent.add(shape);
  return { stage, shape };
}

describe("relation badge lookup by id", () => {
  it("finds badge groups via index when drawId contains spaces (Konva # selector breaks)", () => {
    const drawId = "file-parent:asset_edpv1_802470:ROV 622:hash-shape-file-parent";
    const badgeGroupId = `rbadge_${drawId}`;

    const stage = new Konva.Group() as unknown as Konva.Stage;
    const shapeParent = new Konva.Group();
    (stage as unknown as Konva.Group).add(shapeParent);

    const badgeGroup = new Konva.Group({ id: badgeGroupId, name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));
    shapeParent.add(badgeGroup);

    const badgeGroupIndex = new Map<string, Konva.Group>([[drawId, badgeGroup]]);

    expect(shapeParent.findOne(`#${badgeGroupId}`)).toBeUndefined();
    expect(findRelationBadgeGroup(drawId, badgeGroupIndex)).toBe(badgeGroup);
  });

  it("resolves via index without Konva stage tree traversal", () => {
    const drawId = "shape-1";
    const badgeGroup = new Konva.Group({ id: `rbadge_${drawId}`, name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));

    const stage = {
      find: vi.fn(() => {
        throw new Error("stage.find must not be called when index is populated");
      }),
    } as unknown as Konva.Stage;

    const badgeGroupIndex = new Map<string, Konva.Group>([[drawId, badgeGroup]]);
    expect(findRelationBadgeGroup(drawId, badgeGroupIndex)).toBe(badgeGroup);
    expect(stage.find).not.toHaveBeenCalled();
  });
});

describe("renderRelationBadges hit-test surface (Phase F)", () => {
  let textSpy: ReturnType<typeof mockKonvaTextForBadgeTests>;

  beforeEach(() => {
    textSpy = mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("creates non-listening badge groups for canvas-level hit testing", () => {
    const { stage, shape } = badgeTestHarness();

    const groupId = "g1";
    const bindings = new Map<string, PropertyBinding[]>([[groupId, [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: groupId, fill: "#f87171", relationCount: 3, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const badgeGroup = badgeGroupIndex.get("shape-1");
    expect(badgeGroup).toBeDefined();
    expect(badgeGroup!.listening()).toBe(false);
    expect(badgeClickMetaIndex.get("shape-1")?.targets).toHaveLength(1);
    expect(textSpy).toHaveBeenCalled();
  });

  it("hitTestRelationBadgeClick resolves the badge under the pointer", () => {
    const { stage, shape } = badgeTestHarness();
    shape.setAttr("coreAssetName", "Pump A");

    const groupId = "g1";
    const bindings = new Map<string, PropertyBinding[]>([[groupId, [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: groupId, fill: "#f87171", relationCount: 2, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const bounds = badgeClickMetaIndex.get("shape-1")!.targets[0].bounds;
    const pointer = {
      x: bounds.x + bounds.width / 2,
      y: bounds.y + bounds.height / 2,
    };

    (stage as Konva.Stage & { getPointerPosition: () => typeof pointer }).getPointerPosition = () =>
      pointer;

    const hit = hitTestRelationBadgeClick(stage, badgeClickMetaIndex);
    expect(hit).not.toBeNull();
    expect(hit!.meta.assetExternalId).toBe("asset-1");
    expect(hit!.meta.assetName).toBe("Pump A");
    expect(hit!.target.relationView.externalId).toBe("WorkOrder");
    expect(hit!.target.linkProperty).toBe("asset");
  });
});

describe("badge group GPU cache (Phase I)", () => {
  let textSpy: ReturnType<typeof mockKonvaTextForBadgeTests>;
  let cacheSpy: MockInstance;
  let clearCacheSpy: MockInstance;

  beforeEach(() => {
    textSpy = mockKonvaTextForBadgeTests();
    ({ cacheSpy, clearCacheSpy } = mockBadgeGroupCacheForTests());
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  function renderOneBadge(
    shape: Konva.Rect,
    stage: Konva.Stage,
    badgeGroupIndex: Map<string, Konva.Group>,
    badgeClickMetaIndex: Map<string, unknown>
  ): void {
    const groupId = "g1";
    const bindings = new Map<string, PropertyBinding[]>([[groupId, [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: groupId, fill: "#f87171", relationCount: 3, expression: "workOrders_count > 0" },
    ];
    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex as never
    );
    expect(textSpy).toHaveBeenCalled();
  }

  it("caches badge group after render with capped pixelRatio", () => {
    const { stage, shape } = badgeTestHarness();
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderOneBadge(shape, stage, badgeGroupIndex, badgeClickMetaIndex);

    expect(cacheSpy).toHaveBeenCalledWith({ pixelRatio: expect.any(Number) });
    const firstCall = cacheSpy.mock.calls[0]?.[0] as { pixelRatio?: number } | undefined;
    const pixelRatio = firstCall?.pixelRatio ?? 0;
    expect(pixelRatio).toBeGreaterThanOrEqual(1);
    expect(pixelRatio).toBeLessThanOrEqual(2);
  });

  it("re-caches badge group after reposition updates child geometry", () => {
    const { stage, shape } = badgeTestHarness();
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderOneBadge(shape, stage, badgeGroupIndex, badgeClickMetaIndex);
    cacheSpy.mockClear();
    clearCacheSpy.mockClear();

    shape.x(30);
    repositionRelationBadgeGroup(shape, badgeGroupIndex.get("shape-1")!);

    expect(clearCacheSpy).toHaveBeenCalled();
    expect(cacheSpy).toHaveBeenCalledWith({ pixelRatio: expect.any(Number) });
  });

  it("clears cache before destroying badge group", () => {
    const { stage, shape } = badgeTestHarness();
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderOneBadge(shape, stage, badgeGroupIndex, badgeClickMetaIndex);
    clearCacheSpy.mockClear();

    renderRelationBadges(
      shape,
      "shape-1",
      [],
      stage,
      new Map(),
      badgeGroupIndex,
      badgeClickMetaIndex as never,
      { forceClear: true }
    );

    expect(clearCacheSpy).toHaveBeenCalled();
    expect(badgeGroupIndex.has("shape-1")).toBe(false);
  });
});

describe("relationBadgeLiveForDrawId", () => {
  it("detects badge on parent when index is empty", () => {
    const parent = new Konva.Group();
    const badgeGroup = new Konva.Group({ id: "rbadge_shape-1", name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));
    parent.add(badgeGroup);

    const badgeGroupIndex = new Map<string, Konva.Group>();
    expect(relationBadgeLiveForDrawId("shape-1", badgeGroupIndex, parent)).toBe(true);
    expect(findRelationBadgeGroup("shape-1", badgeGroupIndex)).toBeUndefined();
  });
});

describe("destroyAllRelationBadgeGroupsOnStage", () => {
  let cacheMocks: ReturnType<typeof mockBadgeGroupCacheForTests>;

  beforeEach(() => {
    cacheMocks = mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("destroys every rbadge group and clears cache", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const parent = new Konva.Group();
    (stage as unknown as Konva.Group).add(parent);

    const badgeGroup = new Konva.Group({ id: "rbadge_shape-1", name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));
    parent.add(badgeGroup);

    const badgeGroupIndex = new Map<string, Konva.Group>([["shape-1", badgeGroup]]);
    const badgeClickMetaIndex = new Map([["shape-1", { group: badgeGroup, targets: [] }]]);

    expect(
      destroyAllRelationBadgeGroupsOnStage(stage, badgeGroupIndex, badgeClickMetaIndex as never)
    ).toBe(true);
    expect(parent.getChildren()).toHaveLength(0);
    expect(badgeGroupIndex.size).toBe(0);
    expect(badgeClickMetaIndex.size).toBe(0);
    expect(cacheMocks.clearCacheSpy).toHaveBeenCalled();
  });
});

describe("renderRelationBadges empty-output clear guard", () => {
  beforeEach(() => {
    mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("keeps existing badges on transient empty outputs without forceClear", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const parent = new Konva.Group();
    (stage as unknown as Konva.Group).add(parent);
    const shape = new Konva.Rect({ id: "shape-1", width: 40, height: 40, x: 10, y: 10 });
    parent.add(shape);

    const badgeGroup = new Konva.Group({ id: "rbadge_shape-1", name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));
    parent.add(badgeGroup);

    const badgeGroupIndex = new Map<string, Konva.Group>([["shape-1", badgeGroup]]);
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      undefined,
      stage,
      new Map(),
      badgeGroupIndex,
      badgeClickMetaIndex as never
    );

    expect(badgeGroupIndex.has("shape-1")).toBe(true);
    expect(parent.getChildren()).toHaveLength(2);
  });

  it("destroys existing badges on full-paint empty outputs with forceClear", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const parent = new Konva.Group();
    (stage as unknown as Konva.Group).add(parent);
    const shape = new Konva.Rect({ id: "shape-1", width: 40, height: 40, x: 10, y: 10 });
    parent.add(shape);

    const badgeGroup = new Konva.Group({ id: "rbadge_shape-1", name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));
    parent.add(badgeGroup);

    const badgeGroupIndex = new Map<string, Konva.Group>([["shape-1", badgeGroup]]);
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      undefined,
      stage,
      new Map(),
      badgeGroupIndex,
      badgeClickMetaIndex as never,
      { forceClear: true }
    );

    expect(badgeGroupIndex.has("shape-1")).toBe(false);
    expect(parent.getChildren()).toHaveLength(1);
  });
});

describe("applyRelationFillToKonvaNode", () => {
  it("stores and restores original fill when clearing relation fill", () => {
    const layer = new Konva.Group();
    const shape = new Konva.Rect({
      width: 20,
      height: 20,
      fill: "#ffffff",
      stroke: "#000000",
      strokeWidth: 2,
    });
    layer.add(shape);

    applyRelationFillToKonvaNode(shape, "#22c55e");
    expect(shape.attrs.fill).toContain("34");

    applyRelationFillToKonvaNode(shape, undefined);
    expect(shape.attrs.fill).toBe("#ffffff");
    expect(shape.attrs.stroke).toBe("#000000");
  });
});

describe("isPointerOverRelationBadge", () => {
  let textSpy: ReturnType<typeof mockKonvaTextForBadgeTests>;

  beforeEach(() => {
    textSpy = mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("returns true when pointer is inside badge bounds", () => {
    const { stage, shape } = badgeTestHarness();
    const groupId = "g1";
    const bindings = new Map<string, PropertyBinding[]>([[groupId, [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: groupId, fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(textSpy).toHaveBeenCalled();

    const bounds = badgeClickMetaIndex.get("shape-1")!.targets[0].bounds;
    (
      stage as Konva.Stage & { getPointerPosition: () => { x: number; y: number } }
    ).getPointerPosition = () => ({ x: bounds.x + 2, y: bounds.y + 2 });

    expect(isPointerOverRelationBadge(stage, badgeClickMetaIndex)).toBe(true);
  });
});

describe("isLiveRelationBadgeGroup", () => {
  it("returns false for empty groups", () => {
    const empty = new Konva.Group();
    expect(isLiveRelationBadgeGroup(empty)).toBe(false);
    const live = new Konva.Group();
    live.add(new Konva.Rect({ width: 1, height: 1 }));
    expect(isLiveRelationBadgeGroup(live)).toBe(true);
  });
});

describe("destroyRelationBadgeForShapeNode", () => {
  it("removes badge group for shape via index", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const parent = new Konva.Group();
    (stage as unknown as Konva.Group).add(parent);
    const shape = new Konva.Rect({ id: "shape-1", width: 10, height: 10 });
    parent.add(shape);
    const badgeGroup = new Konva.Group({ id: "rbadge_shape-1" });
    badgeGroup.add(new Konva.Rect({ width: 1, height: 1 }));
    parent.add(badgeGroup);
    const index = new Map([["shape-1", badgeGroup]]);

    destroyRelationBadgeForShapeNode(stage, shape, "shape-1", index);
    expect(index.has("shape-1")).toBe(false);
    expect(parent.getChildren()).toHaveLength(1);
  });
});

describe("cacheAllBadgeGroups", () => {
  it("caches uncached live badge groups", () => {
    const cacheSpy = vi.spyOn(Konva.Group.prototype, "cache").mockImplementation(function (
      this: Konva.Group
    ) {
      return this;
    });
    vi.spyOn(Konva.Group.prototype, "isCached").mockReturnValue(false);

    const group = new Konva.Group();
    group.add(new Konva.Rect({ width: 1, height: 1 }));
    const index = new Map([["shape-1", group]]);

    cacheAllBadgeGroups(index);
    expect(cacheSpy).toHaveBeenCalled();
    cacheSpy.mockRestore();
  });

  it("skips already-cached groups", () => {
    const cacheSpy = vi.spyOn(Konva.Group.prototype, "cache").mockImplementation(function (
      this: Konva.Group
    ) {
      return this;
    });
    vi.spyOn(Konva.Group.prototype, "isCached").mockReturnValue(true);

    const group = new Konva.Group();
    group.add(new Konva.Rect({ width: 1, height: 1 }));
    cacheAllBadgeGroups(new Map([["shape-1", group]]));
    expect(cacheSpy).not.toHaveBeenCalled();
    cacheSpy.mockRestore();
  });
});

describe("hitTestRelationBadgeClick edge cases", () => {
  let textSpy: ReturnType<typeof mockKonvaTextForBadgeTests>;

  beforeEach(() => {
    textSpy = mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("returns null when pointer position is unavailable", () => {
    const stage = { getPointerPosition: () => null } as unknown as Konva.Stage;
    expect(hitTestRelationBadgeClick(stage, new Map())).toBeNull();
  });

  it("skips click meta without assetExternalId", () => {
    const { stage, shape } = badgeTestHarness();
    const groupId = "g1";
    const bindings = new Map<string, PropertyBinding[]>([[groupId, [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: groupId, fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    shape.setAttr("coreAssetExternalId", undefined);
    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(textSpy).toHaveBeenCalled();
    expect(badgeClickMetaIndex.size).toBe(0);

    (
      stage as Konva.Stage & { getPointerPosition: () => { x: number; y: number } }
    ).getPointerPosition = () => ({ x: 20, y: 20 });
    expect(hitTestRelationBadgeClick(stage, badgeClickMetaIndex)).toBeNull();
  });

  it("prefers the badge group with the higher z-index", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([
      ["g1", [relationBinding()]],
      [
        "g2",
        [
          {
            ...relationBinding(),
            relationView: { space: "sp", externalId: "Activity", version: "v1" },
          },
        ],
      ],
    ]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "a > 0" },
      { id: "g2", fill: "#60a5fa", relationCount: 2, expression: "b > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const meta = badgeClickMetaIndex.get("shape-1")!;
    meta.group.setZIndex(5);
    const pointer = {
      x: meta.targets[0].bounds.x + 2,
      y: meta.targets[0].bounds.y + 2,
    };
    (stage as Konva.Stage & { getPointerPosition: () => typeof pointer }).getPointerPosition = () =>
      pointer;

    const hit = hitTestRelationBadgeClick(stage, badgeClickMetaIndex);
    expect(hit?.target.relationView.externalId).toBe("WorkOrder");
  });
});

describe("findRelationBadgeGroup stale entries", () => {
  it("removes and returns undefined for empty indexed groups", () => {
    const emptyGroup = new Konva.Group({ id: "rbadge_shape-1" });
    const index = new Map([["shape-1", emptyGroup]]);
    expect(findRelationBadgeGroup("shape-1", index)).toBeUndefined();
    expect(index.has("shape-1")).toBe(false);
  });
});

describe("isPointerOverRelationBadge edge cases", () => {
  beforeEach(() => {
    mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("returns false when pointer position is unavailable", () => {
    const stage = { getPointerPosition: () => null } as unknown as Konva.Stage;
    expect(isPointerOverRelationBadge(stage, new Map())).toBe(false);
  });
});

describe("destroyRelationBadgeForShapeNode guards", () => {
  it("no-ops when stage is undefined", () => {
    const shape = new Konva.Rect({ id: "shape-1", width: 10, height: 10 });
    const index = new Map<string, Konva.Group>();
    destroyRelationBadgeForShapeNode(undefined, shape, "shape-1", index);
    expect(index.size).toBe(0);
  });
});

describe("renderRelationBadges guards", () => {
  beforeEach(() => {
    mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("returns early for rbadge_ shape nodes", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const badgeShape = new Konva.Group({ id: "rbadge_inner" });
    const index = new Map<string, Konva.Group>();
    renderRelationBadges(
      badgeShape,
      "inner",
      [{ id: "g1", fill: "#f00", relationCount: 1, expression: "x > 0" }],
      stage,
      new Map(),
      index,
      new Map()
    );
    expect(index.size).toBe(0);
  });

  it("returns early when stage is undefined", () => {
    const shape = new Konva.Rect({ id: "shape-1", width: 10, height: 10 });
    const index = new Map<string, Konva.Group>();
    renderRelationBadges(shape, "shape-1", [], undefined, new Map(), index, new Map());
    expect(index.size).toBe(0);
  });

  it("returns early when shape has no parent during badge render", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const shape = new Konva.Rect({
      id: "shape-orphan",
      width: 40,
      height: 40,
      coreAssetExternalId: "asset-1",
    });
    const groupId = "g1";
    const bindings = new Map<string, PropertyBinding[]>([[groupId, [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: groupId, fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-orphan",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(badgeGroupIndex.size).toBe(0);
  });

  it("renders warning badge with exclamation count", () => {
    const { stage, shape } = badgeTestHarness();
    const warningBinding: PropertyBinding = {
      ...relationBinding(),
      property: "alerts",
      relationView: { space: "sp", externalId: "Alert", version: "v1" },
    };
    const bindings = new Map<string, PropertyBinding[]>([["g-warn", [warningBinding]]]);
    const outputs: RuleOutput[] = [
      {
        id: "g-warn",
        fill: "#fbbf24",
        relationCount: 0,
        expression: "alerts_count > 0",
      },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(badgeGroupIndex.get("shape-1")?.getChildren().length).toBeGreaterThan(0);
  });
});

describe("destroyAllRelationBadgeGroupsOnStage without index entry", () => {
  beforeEach(() => {
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("destroys orphan badge groups not present in the index", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const parent = new Konva.Group();
    (stage as unknown as Konva.Group).add(parent);

    const badgeGroup = new Konva.Group({ id: "rbadge_orphan", name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));
    parent.add(badgeGroup);

    const badgeGroupIndex = new Map<string, Konva.Group>();
    expect(destroyAllRelationBadgeGroupsOnStage(stage, badgeGroupIndex)).toBe(true);
    expect(parent.getChildren()).toHaveLength(0);
  });
});

describe("repositionRelationBadgeGroup", () => {
  beforeEach(() => {
    mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("updates click meta bounds and defers batch draw when requested", () => {
    const { stage, shape } = badgeTestHarness();
    const groupId = "g1";
    const bindings = new Map<string, PropertyBinding[]>([[groupId, [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: groupId, fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex,
      { deferBatchDraw: true }
    );

    const badgeGroup = badgeGroupIndex.get("shape-1")!;
    const before = badgeClickMetaIndex.get("shape-1")!.targets[0].bounds;
    shape.x(30);
    repositionRelationBadgeGroup(shape, badgeGroup, {
      deferBatchDraw: true,
      badgeClickMetaIndex,
    });
    const after = badgeClickMetaIndex.get("shape-1")!.targets[0].bounds;
    expect(after.x).not.toBe(before.x);
  });
});

describe("relation badge hit-test edge cases", () => {
  beforeEach(() => {
    mockKonvaTextForBadgeTests();
    mockBadgeGroupCacheForTests();
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("hitTestRelationBadgeClick returns null when pointer is missing", () => {
    const stage = {
      getPointerPosition: () => null,
    } as unknown as Konva.Stage;
    const clickMetaIndex = new Map();
    expect(hitTestRelationBadgeClick(stage, clickMetaIndex)).toBeNull();
  });

  it("isPointerOverRelationBadge returns false when pointer is missing", () => {
    const stage = {
      getPointerPosition: () => null,
    } as unknown as Konva.Stage;
    expect(isPointerOverRelationBadge(stage, new Map())).toBe(false);
  });

  it("applyRelationFillToKonvaNode restores original attrs when fill cleared", () => {
    const node = new Konva.Rect({
      fill: "#00ff00",
      stroke: "#000000",
      strokeWidth: 2,
    });
    applyRelationFillToKonvaNode(node, "#ff0000");
    applyRelationFillToKonvaNode(node, undefined);
    expect(node.fill()).toBe("#00ff00");
  });

  it("hitTestRelationBadgeClick selects highest z-index overlapping badge", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const badgeGroup = badgeGroupIndex.get("shape-1")!;
    badgeGroup.zIndex(5);
    const meta = badgeClickMetaIndex.get("shape-1")!;
    meta.targets[0].bounds = { x: 0, y: 0, width: 20, height: 20 };

    const stageWithPointer = {
      getPointerPosition: () => ({ x: 15, y: 15 }),
    } as unknown as Konva.Stage;

    const hit = hitTestRelationBadgeClick(stageWithPointer, badgeClickMetaIndex);
    expect(hit?.meta.assetExternalId).toBe("asset-1");
  });

  it("hitTestRelationBadgeClick skips targets missing relationView", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const meta = badgeClickMetaIndex.get("shape-1")!;
    meta.targets[0].relationView = undefined;

    const stageWithPointer = {
      getPointerPosition: () => ({ x: 15, y: 15 }),
    } as unknown as Konva.Stage;

    expect(hitTestRelationBadgeClick(stageWithPointer, badgeClickMetaIndex)).toBeNull();
  });

  it("relationBadgeLiveForDrawId returns false when badge is not on parent", () => {
    const parent = new Konva.Group();
    expect(relationBadgeLiveForDrawId("shape-missing", new Map(), parent)).toBe(false);
  });

  it("isLiveRelationBadgeGroup returns false for empty badge group", () => {
    const group = new Konva.Group({ name: "relation-badge-group" });
    expect(isLiveRelationBadgeGroup(group)).toBe(false);
  });

  it("destroyRelationBadgeForShapeNode removes indexed badge for shape key", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();
    mockBadgeGroupCacheForTests();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    destroyRelationBadgeForShapeNode(stage, shape, "shape-1", badgeGroupIndex);
    expect(badgeGroupIndex.has("shape-1")).toBe(false);
  });

  it("cacheAllBadgeGroups caches every indexed badge group", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 2, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();
    const { cacheSpy } = mockBadgeGroupCacheForTests();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    cacheAllBadgeGroups(badgeGroupIndex);
    expect(cacheSpy).toHaveBeenCalled();
    cacheSpy.mockRestore();
  });

  it("relationBadgeLiveForDrawId returns false after badge group is destroyed", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    const parent = shape.getParent();
    expect(relationBadgeLiveForDrawId("shape-1", badgeGroupIndex, parent)).toBe(true);
    badgeGroupIndex.get("shape-1")?.destroy();
    badgeGroupIndex.delete("shape-1");
    expect(relationBadgeLiveForDrawId("shape-1", badgeGroupIndex, parent)).toBe(false);
  });

  it("applyRelationFillToKonvaNode no-ops when clearing fill without stored original", () => {
    const shape = new Konva.Rect({ fill: "#abcdef", width: 10, height: 10 });
    applyRelationFillToKonvaNode(shape, undefined);
    expect(shape.fill()).toBe("#abcdef");
  });

  it("renderRelationBadges renders briefcase icon with numeric count", () => {
    const { stage, shape } = badgeTestHarness();
    const workBinding = relationBinding();
    const bindings = new Map<string, PropertyBinding[]>([["g-brief", [workBinding]]]);
    const outputs: RuleOutput[] = [
      {
        id: "g-brief",
        fill: "#86efac",
        relationCount: 4,
        expression: "workOrders_count > 0",
      },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const badgeGroup = badgeGroupIndex.get("shape-1");
    expect(badgeGroup?.getChildren().length).toBeGreaterThan(3);
    expect(badgeClickMetaIndex.get("shape-1")?.targets[0]?.linkProperty).toBe("asset");
  });

  it("renderRelationBadges clears badges when outputs are non-relation rules", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(badgeGroupIndex.has("shape-1")).toBe(true);

    renderRelationBadges(
      shape,
      "shape-1",
      [{ id: "scalar", fill: "#fff", expression: "latest_value > 1" }],
      stage,
      new Map(),
      badgeGroupIndex,
      badgeClickMetaIndex,
      { forceClear: true }
    );
    expect(badgeGroupIndex.has("shape-1")).toBe(false);
  });

  it("destroyRelationBadgeForShapeNode destroys orphan badge via parent lookup", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const parent = new Konva.Group();
    (stage as unknown as Konva.Group).add(parent);
    const shape = new Konva.Rect({ id: "shape-orphan", width: 10, height: 10 });
    parent.add(shape);
    const badgeGroup = new Konva.Group({ id: "rbadge_shape-orphan", name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 1, height: 1 }));
    parent.add(badgeGroup);

    destroyRelationBadgeForShapeNode(stage, shape, "shape-orphan", new Map());
    expect(parent.getChildren()).toHaveLength(1);
  });

  it("repositionRelationBadgeGroup no-ops when shape has no parent", () => {
    const badgeGroup = new Konva.Group();
    badgeGroup.add(new Konva.Rect({ width: 1, height: 1 }));
    const shape = new Konva.Rect({ width: 10, height: 10 });
    expect(() => repositionRelationBadgeGroup(shape, badgeGroup)).not.toThrow();
  });

  it("relationBadgeLiveForDrawId returns false when parent lacks getChildren", () => {
    const parent = {} as Konva.Container;
    expect(relationBadgeLiveForDrawId("shape-1", new Map(), parent)).toBe(false);
  });

  it("renderRelationBadges renders multiple relation badges on one shape", () => {
    const { stage, shape } = badgeTestHarness();
    const activityBinding: PropertyBinding = {
      ...relationBinding(),
      property: "activities",
      relationView: { space: "sp", externalId: "Activity", version: "v1" },
    };
    const bindings = new Map<string, PropertyBinding[]>([
      ["g1", [relationBinding()]],
      ["g2", [activityBinding]],
    ]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 2, expression: "workOrders_count > 0" },
      { id: "g2", fill: "#60a5fa", relationCount: 5, expression: "activities_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    expect(badgeClickMetaIndex.get("shape-1")?.targets).toHaveLength(2);
  });

  it("isPointerOverRelationBadge returns false when pointer is outside badge bounds", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    (
      stage as Konva.Stage & { getPointerPosition: () => { x: number; y: number } }
    ).getPointerPosition = () => ({ x: -100, y: -100 });
    expect(isPointerOverRelationBadge(stage, badgeClickMetaIndex)).toBe(false);
  });

  it("applyRelationFillToKonvaNode keeps raw fill when canvas transform throws", () => {
    const node = new Konva.Rect({ fill: "#112233", width: 10, height: 10 });
    const spy = vi.spyOn(canvasRuleApply, "applyRelationFillForCanvas").mockImplementation(() => {
      throw new Error("transform failed");
    });
    applyRelationFillToKonvaNode(node, "#ff0000");
    expect(node.fill()).toBe("#ff0000");
    spy.mockRestore();
  });

  it("renderRelationBadges uses flag icon glyph as fallback", () => {
    const { stage, shape } = badgeTestHarness();
    const flagBinding: PropertyBinding = {
      ...relationBinding(),
      property: "flags",
      relationView: { space: "sp", externalId: "Flag", version: "v1" },
    };
    const bindings = new Map<string, PropertyBinding[]>([["g-flag", [flagBinding]]]);
    const outputs: RuleOutput[] = [
      {
        id: "g-flag",
        fill: "#a78bfa",
        relationCount: 0,
        expression: "flags_all == true",
      },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(badgeGroupIndex.get("shape-1")?.getChildren().length).toBeGreaterThan(0);
  });

  it("repositionRelationBadgeGroup batches draw immediately when deferBatchDraw is false", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    const badgeGroup = badgeGroupIndex.get("shape-1")!;
    const batchDraw = vi.fn();
    const layer = { batchDraw };
    vi.spyOn(badgeGroup.getParent()!, "getLayer").mockReturnValue(layer as never);
    repositionRelationBadgeGroup(shape, badgeGroup);
    expect(batchDraw).toHaveBeenCalled();
  });

  it("destroyAllRelationBadgeGroupsOnStage clears click meta index entries", () => {
    const stage = new Konva.Group() as unknown as Konva.Stage;
    const parent = new Konva.Group();
    (stage as unknown as Konva.Group).add(parent);
    const badgeGroup = new Konva.Group({ id: "rbadge_shape-meta", name: "relation-badge-group" });
    badgeGroup.add(new Konva.Rect({ width: 10, height: 10 }));
    parent.add(badgeGroup);
    const badgeGroupIndex = new Map<string, Konva.Group>([["shape-meta", badgeGroup]]);
    const badgeClickMetaIndex = new Map([["shape-meta", { group: badgeGroup, targets: [] }]]);

    expect(
      destroyAllRelationBadgeGroupsOnStage(stage, badgeGroupIndex, badgeClickMetaIndex as never)
    ).toBe(true);
    expect(badgeClickMetaIndex.size).toBe(0);
  });

  it("renderRelationBadges omits click meta when shape has no asset external id", () => {
    const { stage, shape } = badgeTestHarness();
    shape.setAttr("coreAssetExternalId", undefined);
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(badgeClickMetaIndex.size).toBe(0);
  });

  it("renderRelationBadges renders bell icon glyph for notification relations", () => {
    const { stage, shape } = badgeTestHarness();
    const bellBinding: PropertyBinding = {
      ...relationBinding(),
      property: "notifications",
      relationView: { space: "sp", externalId: "Notification", version: "v1" },
    };
    const bindings = new Map<string, PropertyBinding[]>([["g-bell", [bellBinding]]]);
    const outputs: RuleOutput[] = [
      {
        id: "g-bell",
        fill: "#fcd34d",
        relationCount: 2,
        expression: "notifications_count > 0",
      },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );
    expect(badgeGroupIndex.get("shape-1")?.getChildren().length).toBeGreaterThan(3);
  });

  it("hitTestRelationBadgeClick returns null when pointer is outside badge bounds", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const stageWithPointer = {
      ...stage,
      getPointerPosition: () => ({ x: -100, y: -100 }),
    } as unknown as Konva.Stage;

    const hit = hitTestRelationBadgeClick(stageWithPointer, badgeClickMetaIndex);
    expect(hit).toBeNull();
  });

  it("repositionRelationBadgeGroup updates badge position for live group", () => {
    mockKonvaTextForBadgeTests();
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const group = badgeGroupIndex.get("shape-1");
    expect(group).toBeDefined();
    const pointer = group?.children?.find((child) => child.getClassName() === "Line") as
      | Konva.Line
      | undefined;
    const pointsSpy = pointer ? vi.spyOn(pointer, "points") : undefined;
    repositionRelationBadgeGroup(shape, group!, { badgeClickMetaIndex });
    expect(group?.x()).toBeDefined();
    expect(pointsSpy).toHaveBeenCalled();
  });

  it("renderRelationBadges can defer batch draw after painting badges", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();
    const drawSpy = vi.spyOn(Konva.Layer.prototype, "batchDraw").mockImplementation(function (
      this: Konva.Layer
    ) {
      return this;
    });

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex,
      { deferBatchDraw: true }
    );

    expect(drawSpy).not.toHaveBeenCalled();
    drawSpy.mockRestore();
  });

  it("isPointerOverRelationBadge returns false when no badges exist", () => {
    const stage = {
      getPointerPosition: () => ({ x: 0, y: 0 }),
    } as unknown as Konva.Stage;
    expect(isPointerOverRelationBadge(stage, new Map())).toBe(false);
  });

  it("isLiveRelationBadgeGroup returns false for non-badge groups", () => {
    const group = new Konva.Group({ name: "other-group" });
    expect(isLiveRelationBadgeGroup(group)).toBe(false);
  });

  it("isPointerOverRelationBadge returns true when pointer is inside badge bounds", () => {
    const { stage, shape } = badgeTestHarness();
    const bindings = new Map<string, PropertyBinding[]>([["g1", [relationBinding()]]]);
    const outputs: RuleOutput[] = [
      { id: "g1", fill: "#f87171", relationCount: 1, expression: "workOrders_count > 0" },
    ];
    const badgeGroupIndex = new Map<string, Konva.Group>();
    const badgeClickMetaIndex = new Map();

    renderRelationBadges(
      shape,
      "shape-1",
      outputs,
      stage,
      bindings,
      badgeGroupIndex,
      badgeClickMetaIndex
    );

    const meta = [...badgeClickMetaIndex.values()][0];
    const target = meta?.targets[0];
    const stageWithPointer = {
      ...stage,
      getPointerPosition: () => ({
        x: (target?.bounds.x ?? 0) + 2,
        y: (target?.bounds.y ?? 0) + 2,
      }),
    } as unknown as Konva.Stage;

    expect(isPointerOverRelationBadge(stageWithPointer, badgeClickMetaIndex)).toBe(true);
  });
});

describe("applyRelationFillToKonvaNode", () => {
  it("restores original attrs when overlay fill is cleared", () => {
    const layer = new Konva.Layer();
    const rect = new Konva.Rect({ fill: "#aaaaaa", stroke: "#bbbbbb", strokeWidth: 3 });
    layer.add(rect);
    const batchDraw = vi.spyOn(layer, "batchDraw");

    applyRelationFillToKonvaNode(rect, "#ff0000");
    applyRelationFillToKonvaNode(rect, undefined);

    expect(rect.attrs.fill).toBe("#aaaaaa");
    expect(rect.attrs.stroke).toBe("#bbbbbb");
    expect(rect.attrs.strokeWidth).toBe(3);
    expect(batchDraw).toHaveBeenCalled();
  });

  it("no-ops when clearing fill on node without prior overlay", () => {
    const rect = new Konva.Rect();
    applyRelationFillToKonvaNode(rect, undefined);
    expect(rect.attrs.fill).toBeUndefined();
  });

  it("uses raw fill when canvas normalization throws", () => {
    const layer = new Konva.Layer();
    const rect = new Konva.Rect();
    layer.add(rect);
    vi.spyOn(canvasRuleApply, "applyRelationFillForCanvas").mockImplementation(() => {
      throw new Error("normalize failed");
    });

    applyRelationFillToKonvaNode(rect, "#123456");
    expect(rect.attrs.fill).toBe("#123456");
  });

  it("stores original attrs before applying overlay fill", () => {
    const rect = new Konva.Rect({ fill: "#111111" });
    applyRelationFillToKonvaNode(rect, "#222222");
    expect((rect.attrs._originalAttrs as { fill?: string }).fill).toBe("#111111");
    expect(rect.attrs.fill).not.toBe("#111111");
  });
});

describe("pointerInParentSpace guards", () => {
  it("hitTestRelationBadgeClick skips meta when badge group has no parent", () => {
    const group = new Konva.Group();
    const clickMetaIndex = new Map([
      [
        "shape-1",
        {
          group,
          assetExternalId: "asset-1",
          assetSpace: "sp",
          assetName: "Pump",
          targets: [
            {
              relationView: { space: "rs", externalId: "WO", version: "v1" },
              linkProperty: "asset",
              bounds: { x: 0, y: 0, width: 20, height: 20 },
            },
          ],
        },
      ],
    ]);
    const stage = {
      getPointerPosition: () => ({ x: 5, y: 5 }),
    } as unknown as Konva.Stage;
    expect(hitTestRelationBadgeClick(stage, clickMetaIndex as never)).toBeNull();
  });
});
