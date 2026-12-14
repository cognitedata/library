import { describe, expect, it } from "vitest";
import {
  assertCDFNode,
  assertCDFNodes,
  isAnnotationEdge,
  isCDFNode,
  isEdgeWithEndNode,
  optionalCDFNodeAt,
} from "./type-guards";

describe("type-guards", () => {
  const validNode = {
    externalId: "n1",
    space: "s",
    instanceType: "node" as const,
  };

  describe("isCDFNode", () => {
    it("is false for nullish and primitives", () => {
      expect(isCDFNode(null)).toBe(false);
      expect(isCDFNode(undefined)).toBe(false);
      expect(isCDFNode("x")).toBe(false);
    });

    it("is false when required fields missing or wrong instanceType", () => {
      expect(isCDFNode({})).toBe(false);
      expect(isCDFNode({ externalId: "a", space: "s" })).toBe(false);
      expect(isCDFNode({ externalId: "a", space: "s", instanceType: "bad" })).toBe(false);
    });

    it("is true for valid node and edge", () => {
      expect(isCDFNode(validNode)).toBe(true);
      expect(
        isCDFNode({
          externalId: "e1",
          space: "s",
          instanceType: "edge",
        })
      ).toBe(true);
    });
  });

  describe("assertCDFNode", () => {
    it("throws on invalid input", () => {
      expect(() => assertCDFNode(null)).toThrow(/Expected a CDF DMS node/);
    });

    it("returns node when valid", () => {
      expect(assertCDFNode(validNode)).toEqual(validNode);
    });
  });

  describe("assertCDFNodes", () => {
    it("throws with index when one item invalid", () => {
      expect(() => assertCDFNodes([validNode, {}])).toThrow(/index 1/);
    });

    it("maps valid nodes", () => {
      expect(assertCDFNodes([validNode])).toEqual([validNode]);
    });
  });

  describe("optionalCDFNodeAt", () => {
    it("returns undefined for missing array or index", () => {
      expect(optionalCDFNodeAt(undefined, 0)).toBeUndefined();
      expect(optionalCDFNodeAt([], 0)).toBeUndefined();
    });

    it("returns undefined when element not a node", () => {
      expect(optionalCDFNodeAt([{}], 0)).toBeUndefined();
    });

    it("returns node when present", () => {
      expect(optionalCDFNodeAt([validNode], 0)).toEqual(validNode);
    });
  });

  describe("isEdgeWithEndNode", () => {
    it("is false without valid endNode", () => {
      expect(isEdgeWithEndNode(validNode)).toBe(false);
      expect(
        isEdgeWithEndNode({
          ...validNode,
          instanceType: "edge",
        })
      ).toBe(false);
    });

    it("is true with endNode space and externalId", () => {
      expect(
        isEdgeWithEndNode({
          externalId: "e1",
          space: "s",
          instanceType: "edge",
          endNode: { space: "t", externalId: "target" },
        })
      ).toBe(true);
    });
  });

  describe("isAnnotationEdge", () => {
    it("is false when externalId or space missing", () => {
      expect(isAnnotationEdge(null)).toBe(false);
      expect(isAnnotationEdge({ externalId: "a" })).toBe(false);
      expect(isAnnotationEdge({ space: "s" })).toBe(false);
    });

    it("is true with minimal shape", () => {
      expect(isAnnotationEdge({ externalId: "a", space: "s" })).toBe(true);
    });
  });
});
