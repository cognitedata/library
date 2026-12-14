import { describe, expect, it } from "vitest";
import { hostOfLinkUrl, normalizeLinkUrl } from "./link-url";

describe("normalizeLinkUrl", () => {
  it("adds https:// to a bare host", () => {
    expect(normalizeLinkUrl("google.com")).toBe("https://google.com");
    expect(normalizeLinkUrl("www.example.com/a?b=1#c")).toBe("https://www.example.com/a?b=1#c");
  });

  it("keeps http and https URLs", () => {
    expect(normalizeLinkUrl("http://example.com")).toBe("http://example.com");
    expect(normalizeLinkUrl("https://example.com/x")).toBe("https://example.com/x");
    expect(normalizeLinkUrl("HTTPS://Example.com")).toBe("HTTPS://Example.com");
  });

  it("trims surrounding spaces", () => {
    expect(normalizeLinkUrl("  google.com  ")).toBe("https://google.com");
  });

  it("treats host:port as a host, not a scheme", () => {
    expect(normalizeLinkUrl("localhost:3001")).toBe("https://localhost:3001");
    expect(normalizeLinkUrl("example.com:8080/path")).toBe("https://example.com:8080/path");
  });

  it("rejects non-web schemes", () => {
    expect(normalizeLinkUrl("javascript:alert(1)")).toBeNull();
    expect(normalizeLinkUrl("JavaScript:alert(1)")).toBeNull();
    expect(normalizeLinkUrl("mailto:a@b.com")).toBeNull();
    expect(normalizeLinkUrl("data:text/html,hi")).toBeNull();
    expect(normalizeLinkUrl("ftp://example.com")).toBeNull();
  });

  it("rejects empty and whitespace-only input", () => {
    expect(normalizeLinkUrl("")).toBeNull();
    expect(normalizeLinkUrl("   ")).toBeNull();
    expect(normalizeLinkUrl(undefined)).toBeNull();
  });

  it("rejects input with inner spaces", () => {
    expect(normalizeLinkUrl("not a url")).toBeNull();
    expect(normalizeLinkUrl("https://foo bar.com")).toBeNull();
    expect(normalizeLinkUrl("foo%20bar.com")).toBeNull();
  });

  it("keeps spaces in the path", () => {
    expect(normalizeLinkUrl("example.com/my file")).toBe("https://example.com/my file");
  });

  it("rejects a scheme without a host", () => {
    expect(normalizeLinkUrl("https://")).toBeNull();
  });
});

describe("hostOfLinkUrl", () => {
  it("returns the hostname", () => {
    expect(hostOfLinkUrl("https://docs.example.com/a")).toBe("docs.example.com");
  });
});
