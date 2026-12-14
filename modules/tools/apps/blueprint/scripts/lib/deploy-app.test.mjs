#!/usr/bin/env node
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, test } from "node:test";
import zlib from "node:zlib";
import { createAppZip } from "./deploy-app.mjs";

const tempDirs = [];

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function makeTempDir() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "deploy-app-"));
  tempDirs.push(dir);
  return dir;
}

/**
 * Minimal dependency-free zip reader (central directory walk) so the test does not rely on
 * the same library that produced the archive.
 * @param {Buffer} zip
 * @returns {Map<string, Buffer>}
 */
function readZipEntries(zip) {
  const eocdSignature = 0x06054b50;
  let eocd = -1;
  for (let i = zip.length - 22; i >= 0; i--) {
    if (zip.readUInt32LE(i) === eocdSignature) {
      eocd = i;
      break;
    }
  }
  assert.notEqual(eocd, -1, "end of central directory record not found");

  const entryCount = zip.readUInt16LE(eocd + 10);
  let offset = zip.readUInt32LE(eocd + 16);
  const entries = new Map();

  for (let i = 0; i < entryCount; i++) {
    assert.equal(zip.readUInt32LE(offset), 0x02014b50, "bad central directory signature");
    const method = zip.readUInt16LE(offset + 10);
    const compressedSize = zip.readUInt32LE(offset + 20);
    const nameLength = zip.readUInt16LE(offset + 28);
    const extraLength = zip.readUInt16LE(offset + 30);
    const commentLength = zip.readUInt16LE(offset + 32);
    const localOffset = zip.readUInt32LE(offset + 42);
    const name = zip.toString("utf8", offset + 46, offset + 46 + nameLength);

    assert.equal(zip.readUInt32LE(localOffset), 0x04034b50, "bad local header signature");
    const localNameLength = zip.readUInt16LE(localOffset + 26);
    const localExtraLength = zip.readUInt16LE(localOffset + 28);
    const dataStart = localOffset + 30 + localNameLength + localExtraLength;
    const raw = zip.subarray(dataStart, dataStart + compressedSize);

    if (!name.endsWith("/")) {
      entries.set(name, method === 8 ? zlib.inflateRawSync(raw) : raw);
    }
    offset += 46 + nameLength + extraLength + commentLength;
  }
  return entries;
}

test("createAppZip packages the dist directory with entries at the zip root", async () => {
  const root = makeTempDir();
  const dist = path.join(root, "dist");
  fs.mkdirSync(path.join(dist, "assets", "nested"), { recursive: true });
  fs.writeFileSync(path.join(dist, "index.html"), "<!doctype html><title>blueprint</title>");
  fs.writeFileSync(path.join(dist, "assets", "app.js"), "console.log('hello');\n".repeat(200));
  fs.writeFileSync(path.join(dist, "assets", "nested", "data.json"), '{"ok":true}');
  const binary = Buffer.from(Array.from({ length: 512 }, (_, i) => i % 256));
  fs.writeFileSync(path.join(dist, "assets", "blob.bin"), binary);

  const zipPath = path.join(root, "app.zip");
  const logs = [];
  const originalLog = console.log;
  console.log = (...args) => logs.push(args.join(" "));
  let result;
  try {
    result = await createAppZip(dist, zipPath, true);
  } finally {
    console.log = originalLog;
  }

  assert.equal(result, zipPath);
  assert.ok(fs.existsSync(zipPath));
  assert.ok(
    logs.some((line) => line.includes("index.html")),
    "verbose mode logs entries"
  );

  const entries = readZipEntries(fs.readFileSync(zipPath));
  assert.deepEqual([...entries.keys()].sort(), [
    "assets/app.js",
    "assets/blob.bin",
    "assets/nested/data.json",
    "index.html",
  ]);
  assert.equal(
    entries.get("index.html").toString("utf8"),
    "<!doctype html><title>blueprint</title>"
  );
  assert.equal(
    entries.get("assets/app.js").toString("utf8"),
    "console.log('hello');\n".repeat(200)
  );
  assert.equal(entries.get("assets/nested/data.json").toString("utf8"), '{"ok":true}');
  assert.ok(entries.get("assets/blob.bin").equals(binary));
});

test("createAppZip rejects when the build directory is missing", async () => {
  const root = makeTempDir();
  await assert.rejects(
    createAppZip(path.join(root, "missing"), path.join(root, "app.zip")),
    /Build directory .* not found/
  );
});
