import { describe, expect, it } from "vitest";
import {
  type RecordedCall,
  answerEdgeExistsFromRecording,
  canonicalJson,
  createReplayClient,
  describeRead,
  isBlueprintUserRead,
  isBlueprintUserUpsert,
} from "./replay-client";

const userView = {
  source: { type: "view", space: "s", externalId: "BlueprintUser", version: "v1" },
};
const shapeView = {
  source: { type: "view", space: "s", externalId: "CanvasShape", version: "v3" },
};

const calls: RecordedCall[] = [
  {
    path: "instances.retrieve",
    args: [{ items: [{ externalId: "a" }], sources: [shapeView] }],
    result: { items: [{ n: 1 }] },
  },
  {
    path: "instancesApi.retrieve",
    args: [{ items: [{ externalId: "a" }], sources: [shapeView] }],
    result: { items: [{ n: "duplicate" }] },
  },
  { path: "instances.list", args: [{ limit: 1 }], result: { items: ["first"] } },
  { path: "instances.list", args: [{ limit: 1 }], result: { items: ["second"] } },
  {
    path: "instances.list",
    args: [{ limit: 2 }],
    error: { name: "CogniteError", message: "boom", status: 429 },
  },
];

describe("replay client", () => {
  it("answers a read with its recording, whatever the key order of the arguments", async () => {
    const { client, stats } = createReplayClient(calls);
    const result = await client.instances.retrieve({
      sources: [shapeView],
      items: [{ externalId: "a" }],
    } as never);
    expect(result).toEqual({ items: [{ n: 1 }] });
    expect(stats.matched).toBe(1);
  });

  it("serves identical calls in order and repeats the last answer", async () => {
    const { client, stats } = createReplayClient(calls);
    const list = () => client.instances.list({ limit: 1 } as never);
    expect(await list()).toEqual({ items: ["first"] });
    expect(await list()).toEqual({ items: ["second"] });
    expect(await list()).toEqual({ items: ["second"] });
    expect(stats.repeated).toBe(1);
  });

  it("does not hand out the recording itself", async () => {
    const { client } = createReplayClient(calls);
    const first = (await client.instances.list({ limit: 1 } as never)) as unknown as {
      items: string[];
    };
    first.items.push("changed");
    const second = (await client.instances.list({ limit: 1 } as never)) as unknown as {
      items: string[];
    };
    expect(second.items).toEqual(["second"]);
  });

  it("replays a recorded error with its status", async () => {
    const { client } = createReplayClient(calls);
    await expect(client.instances.list({ limit: 2 } as never)).rejects.toMatchObject({
      name: "CogniteError",
      message: "boom",
      status: 429,
    });
  });

  it("throws for a read that was never recorded, and keeps it", async () => {
    const { client, stats } = createReplayClient(calls);
    await expect(client.instances.list({ limit: 3 } as never)).rejects.toThrow(/no recording/);
    expect(stats.unmatched).toHaveLength(1);
  });

  it("can answer unrecorded reads empty, for the steps only a save runs", async () => {
    const { client, setUnrecordedReadMode, stats } = createReplayClient(calls);
    setUnrecordedReadMode("empty");
    expect(await client.instances.list({ limit: 3 } as never)).toEqual({ items: [] });
    expect(await client.instances.query({ with: {} } as never)).toEqual({ items: {} });
    expect(stats.unmatched).toHaveLength(2);
  });

  it("answers an unrecorded user node lookup with not found", async () => {
    const { client, stats } = createReplayClient(calls);
    const result = await client.instances.retrieve({
      items: [{ externalId: "u" }],
      sources: [userView],
    } as never);
    expect(result).toEqual({ items: [] });
    expect(stats.userLookups).toBe(1);
    expect(stats.unmatched).toHaveLength(0);
  });

  it("fakes a success for user node upserts only", async () => {
    const { client, userNodeUpserts, writes } = createReplayClient(calls);
    const userUpsert = { items: [{ instanceType: "node", externalId: "u", sources: [userView] }] };
    await expect(client.instances.upsert(userUpsert as never)).resolves.toEqual({ items: [] });
    expect(userNodeUpserts).toHaveLength(1);
    expect(writes).toHaveLength(0);
  });

  it("captures and rejects every other write", async () => {
    const { client, writes } = createReplayClient(calls);
    const shapeUpsert = {
      items: [{ instanceType: "node", externalId: "s", sources: [shapeView] }],
    };
    await expect(client.instances.upsert(shapeUpsert as never)).rejects.toThrow(/write blocked/);
    await expect(client.instances.delete([{ externalId: "s" }] as never)).rejects.toThrow(
      /write blocked/
    );
    await expect(client.files.upload({ name: "f" } as never)).rejects.toThrow(/write blocked/);
    expect(writes.map((w) => w.path)).toEqual([
      "instances.upsert",
      "instances.delete",
      "files.upload",
    ]);
  });

  it("can capture writes and answer them", async () => {
    const { client, writes, setWriteMode } = createReplayClient(calls);
    setWriteMode("capture");
    await expect(client.instances.delete([{ externalId: "s" }] as never)).resolves.toEqual({
      items: [],
    });
    expect(writes).toHaveLength(1);
  });

  it("describes a read without its values", () => {
    expect(
      describeRead("instances.list", [
        {
          instanceType: "edge",
          filter: {
            and: [
              {
                equals: {
                  property: ["edge", "type"],
                  value: { space: "s", externalId: "some.edge" },
                },
              },
            ],
          },
        },
      ])
    ).toBe("instances.list edge some.edge");
    expect(describeRead("instances.retrieve", [{ sources: [shapeView] }])).toBe(
      "instances.retrieve CanvasShape"
    );
  });

  it("recognizes user node reads and upserts", () => {
    expect(isBlueprintUserRead({ sources: [userView] })).toBe(true);
    expect(isBlueprintUserRead({ sources: [shapeView] })).toBe(false);
    expect(isBlueprintUserRead(undefined)).toBe(false);
    expect(isBlueprintUserUpsert({ items: [{ instanceType: "node", sources: [userView] }] })).toBe(
      true
    );
    expect(isBlueprintUserUpsert({ items: [{ instanceType: "node", sources: [shapeView] }] })).toBe(
      false
    );
    expect(isBlueprintUserUpsert({ items: [] })).toBe(false);
  });

  it("writes equal keys for equal arguments", () => {
    expect(canonicalJson({ b: 1, a: [{ d: 1, c: 2 }] })).toBe(
      canonicalJson({ a: [{ c: 2, d: 1 }], b: 1 })
    );
  });

  describe("edge existence checks", () => {
    const edgeType = { space: "s", externalId: "shape.hasRuleGroup" };
    const otherType = { space: "s", externalId: "bundle.hasRuleGroup" };
    const ref = (externalId: string) => ({ space: "s", externalId });
    const recorded: RecordedCall[] = [
      {
        path: "instances.list",
        args: [{ instanceType: "edge", limit: 1000, filter: { and: [] } }],
        result: {
          items: [
            { externalId: "e1", type: otherType, endNode: ref("rg-1") },
            { externalId: "e2", type: edgeType, endNode: ref("rg-2") },
          ],
        },
      },
    ];
    const check = (endNodes: string[]) => ({
      instanceType: "edge",
      limit: 1,
      filter: {
        and: [
          { equals: { property: ["edge", "type"], value: edgeType } },
          { in: { property: ["edge", "endNode"], values: endNodes.map(ref) } },
        ],
      },
    });

    it("answers from recorded edges of the same type and end node", async () => {
      expect(answerEdgeExistsFromRecording(recorded, check(["rg-2"]))?.items).toHaveLength(1);
      expect(answerEdgeExistsFromRecording(recorded, check(["rg-1"]))?.items).toEqual([]);
      const { client, stats } = createReplayClient(recorded);
      await expect(client.instances.list(check(["rg-2"]) as never)).resolves.toMatchObject({
        items: [{ externalId: "e2" }],
      });
      expect(stats.derived).toBe(1);
      expect(stats.unmatched).toEqual([]);
    });

    it("leaves other unrecorded reads alone", () => {
      expect(
        answerEdgeExistsFromRecording(recorded, { ...check(["rg-2"]), limit: 2 })
      ).toBeUndefined();
      expect(
        answerEdgeExistsFromRecording(recorded, { instanceType: "node", limit: 1 })
      ).toBeUndefined();
    });
  });
});
