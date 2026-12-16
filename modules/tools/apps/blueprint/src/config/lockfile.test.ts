import { describe, expect, it } from "vitest";
import lockfileRaw from "../../package-lock.json?raw";

interface LockfilePackage {
  resolved?: string;
}

interface Lockfile {
  packages?: Record<string, LockfilePackage>;
}

function findDisallowedResolutions(lock: Lockfile): string[] {
  return Object.entries(lock.packages ?? {})
    .filter(([, meta]) => typeof meta.resolved === "string")
    .filter(
      ([, meta]) =>
        !meta.resolved?.startsWith("https://registry.npmjs.org/") &&
        !meta.resolved?.startsWith("file:vendor/")
    )
    .map(([name, meta]) => `${name} -> ${meta.resolved}`);
}

describe("package-lock.json registry guard", () => {
  it("flags packages resolved outside registry.npmjs.org and vendor/", () => {
    const badLock: Lockfile = {
      packages: {
        "node_modules/@cognite/private-pkg": {
          resolved: "https://private.registry.example.com/@cognite/private-pkg-1.0.0.tgz",
        },
        "node_modules/ok-pkg": {
          resolved: "https://registry.npmjs.org/ok-pkg/-/ok-pkg-1.0.0.tgz",
        },
      },
    };
    expect(findDisallowedResolutions(badLock)).toEqual([
      "node_modules/@cognite/private-pkg -> https://private.registry.example.com/@cognite/private-pkg-1.0.0.tgz",
    ]);
  });

  it("package-lock.json resolves packages only from the public npm registry or vendor/", () => {
    const lock = JSON.parse(lockfileRaw) as Lockfile;
    expect(findDisallowedResolutions(lock)).toEqual([]);
  });
});
