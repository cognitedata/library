import { render, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { MessageResponse } from "./MessageResponse";

describe("MessageResponse", () => {
  it("renders fenced code via Streamdown and hides copy button", async () => {
    const { container } = render(<MessageResponse>{"```ts\nconst x = 1;\n```"}</MessageResponse>);
    await waitFor(() => {
      expect(container.querySelector("code")).not.toBeNull();
    });
    expect(container.textContent).toContain("const x = 1;");
    expect(container.querySelectorAll("button").length).toBe(0);
  });
});
