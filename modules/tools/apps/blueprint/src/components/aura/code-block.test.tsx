import { CodeBlock, CodeBlockCopyButton } from "@/components/aura/code-block";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";

describe("CodeBlockCopyButton", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("copies code text to the clipboard", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    vi.spyOn(navigator.clipboard, "writeText").mockImplementation(writeText);

    render(
      <CodeBlock code={"line1\nline2"} language="typescript">
        <CodeBlockCopyButton />
      </CodeBlock>
    );

    const btn = await waitFor(() => screen.getByRole("button"), { timeout: 20000 });
    await user.click(btn);

    expect(writeText).toHaveBeenCalledWith("line1\nline2");
  });
});
