import { describe, expect, it } from "vitest";
import {
  getCogniteErrorCode,
  getCogniteHttpStatus,
  isBatchSizeError,
  isConcurrencyConflict,
} from "./cdf-error-utils";

describe("cdf-error-utils", () => {
  describe("getCogniteHttpStatus", () => {
    it("delegates to underlying shape (null → undefined)", () => {
      expect(getCogniteHttpStatus(null)).toBeUndefined();
    });

    it("reads status when present", () => {
      expect(getCogniteHttpStatus({ status: 400 })).toBe(400);
    });
  });

  describe("getCogniteErrorCode", () => {
    it("returns numeric code", () => {
      expect(getCogniteErrorCode({ code: 409 })).toBe(409);
    });

    it("returns string code", () => {
      expect(getCogniteErrorCode({ code: "E_CUSTOM" })).toBe("E_CUSTOM");
    });

    it("returns undefined when missing or wrong type", () => {
      expect(getCogniteErrorCode({})).toBeUndefined();
      expect(getCogniteErrorCode({ code: {} })).toBeUndefined();
      expect(getCogniteErrorCode(null)).toBeUndefined();
    });
  });

  describe("isConcurrencyConflict", () => {
    it("is true for HTTP 409", () => {
      expect(isConcurrencyConflict({ status: 409 })).toBe(true);
    });

    it("is true for code 409 without status", () => {
      expect(isConcurrencyConflict({ code: 409 })).toBe(true);
    });

    it("is false for other errors", () => {
      expect(isConcurrencyConflict({ status: 404 })).toBe(false);
      expect(isConcurrencyConflict({ code: 404 })).toBe(false);
    });
  });

  describe("isBatchSizeError", () => {
    const hint = "items size must be between 1 and 1000";

    it("is true for 400 with batch hint in message", () => {
      expect(
        isBatchSizeError({
          status: 400,
          message: `Bad Request: ${hint}`,
        })
      ).toBe(true);
      expect(
        isBatchSizeError({
          status: 400,
          errorMessage: hint,
        })
      ).toBe(true);
    });

    it("is false for 400 without hint", () => {
      expect(isBatchSizeError({ status: 400, message: "other" })).toBe(false);
    });

    it("is false for matching message but non-400 status", () => {
      expect(
        isBatchSizeError({
          status: 409,
          message: hint,
        })
      ).toBe(false);
    });
  });
});
