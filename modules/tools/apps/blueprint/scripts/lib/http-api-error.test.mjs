#!/usr/bin/env node
import assert from "node:assert/strict";
import { test } from "node:test";

import { formatApiErrorValue, formatHttpErrorBody, formatUnknownError } from "./http-api-error.mjs";

test("formatApiErrorValue extracts nested Cognite error objects", () => {
  assert.equal(
    formatApiErrorValue({
      error: { code: 409, message: "Version already exists" },
    }),
    "Version already exists"
  );
});

test("formatApiErrorValue stringifies unknown object shapes", () => {
  assert.equal(
    formatApiErrorValue({ code: 409, reason: "conflict" }),
    '{"code":409,"reason":"conflict"}'
  );
});

test("formatHttpErrorBody parses JSON response bodies", () => {
  const body = JSON.stringify({
    error: { code: 409, message: "Version already exists" },
  });

  assert.equal(formatHttpErrorBody(body, 409), "Version already exists");
});

test("formatHttpErrorBody falls back to raw text", () => {
  assert.equal(formatHttpErrorBody("plain text error", 500), "plain text error");
});

test("formatUnknownError prefers structured SDK error data", () => {
  const error = new Error("Request failed | status code: 409");
  error.data = { error: { code: 409, message: "Version already exists" } };

  assert.equal(formatUnknownError(error), "Version already exists");
});
