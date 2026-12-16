import { describe, expect, it } from "vitest";
import { buildAgentMessageBody } from "./buildAgentMessageBody";

describe("buildAgentMessageBody", () => {
  const buildPreamble = (intent: string) => `[Blueprint Context]\nintent=${intent}\n[End Context]`;

  it("prepends preamble on first send", () => {
    const { messageBody, preambleSent } = buildAgentMessageBody(
      "What is Risk?",
      "default",
      false,
      buildPreamble
    );
    expect(messageBody).toContain("[Blueprint Context]");
    expect(messageBody).toContain("What is Risk?");
    expect(preambleSent).toBe(true);
  });

  it("returns user message only when preamble already sent", () => {
    const { messageBody, preambleSent } = buildAgentMessageBody(
      "Follow-up question",
      "default",
      true,
      buildPreamble
    );
    expect(messageBody).toBe("Follow-up question");
    expect(messageBody).not.toContain("[Blueprint Context]");
    expect(preambleSent).toBe(true);
  });
});
