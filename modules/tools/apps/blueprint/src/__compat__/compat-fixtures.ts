import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import type { PayloadDump } from "./compat-dump";
import type { Fixture } from "./compat-run";

export type FixtureIndexEntry = {
  externalId: string;
  name: string;
  ok: boolean;
  error?: string;
  calls: number;
  bytes: number;
};

/** `COMPAT_FIXTURES_DIR`: the export (index.json and blueprints/<externalId>.json). */
export const fixturesDir = (): string | undefined => process.env.COMPAT_FIXTURES_DIR || undefined;

/** `COMPAT_REPORT_DIR` (default: the fixtures directory): where reports and payload dumps go. */
export const reportDir = (): string => process.env.COMPAT_REPORT_DIR || fixturesDir() || ".";

/** `COMPAT_VERSION` names the code under test in reports and dumps (default 1.2.0). */
export const compatVersion = (): string => process.env.COMPAT_VERSION || "1.2.0";

export function readFixtureIndex(dir: string): FixtureIndexEntry[] {
  const index = JSON.parse(readFileSync(path.join(dir, "index.json"), "utf8")) as {
    index: FixtureIndexEntry[];
  };
  const only = process.env.COMPAT_ONLY?.split(",").filter(Boolean);
  return index.index.filter((entry) => !only || only.includes(entry.externalId));
}

export function readFixture(dir: string, externalId: string): Fixture {
  return JSON.parse(readFileSync(path.join(dir, "blueprints", `${externalId}.json`), "utf8"));
}

function ensureDir(dir: string): string {
  mkdirSync(dir, { recursive: true });
  return dir;
}

export function payloadDumpPath(dir: string, version: string, externalId: string): string {
  return path.join(dir, "payloads", version, `${externalId}.json`);
}

export function writePayloadDump(dir: string, dump: PayloadDump): void {
  ensureDir(path.join(dir, "payloads", dump.version));
  writeFileSync(payloadDumpPath(dir, dump.version, dump.externalId), JSON.stringify(dump));
}

export function readPayloadDump(
  dir: string,
  version: string,
  externalId: string
): PayloadDump | undefined {
  const file = payloadDumpPath(dir, version, externalId);
  return existsSync(file) ? (JSON.parse(readFileSync(file, "utf8")) as PayloadDump) : undefined;
}

export function writeReportFile(dir: string, name: string, content: string): void {
  ensureDir(dir);
  writeFileSync(path.join(dir, name), content);
}
