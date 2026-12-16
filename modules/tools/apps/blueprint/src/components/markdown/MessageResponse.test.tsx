import { MessageResponse } from "@/components/markdown/MessageResponse";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

describe("MessageResponse", () => {
  it("renders markdown response content", () => {
    render(<MessageResponse>## Heading</MessageResponse>);
    expect(screen.getByText("Heading")).toBeInTheDocument();
  });

  it("renders fenced code blocks in MessageResponse", () => {
    const { container } = render(
      <MessageResponse>{"```typescript\nconst x = 1;\n```"}</MessageResponse>
    );
    expect(container.querySelector('[data-slot="button"]')).toBeTruthy();
  });

  it("renders inline code in MessageResponse", () => {
    render(<MessageResponse>{"Use `npm test` locally"}</MessageResponse>);
    expect(screen.getByText("npm test")).toBeInTheDocument();
  });

  it("renders extended markdown elements in MessageResponse", () => {
    const { container } = render(
      <MessageResponse>
        {`**bold** and *italic*

> quoted

---

[link](https://example.com)

- one
- two

| h | v |
|---|---|
| a | b |`}
      </MessageResponse>
    );
    expect(container.querySelector("strong")).toBeTruthy();
    expect(container.querySelector("em")).toBeTruthy();
    expect(container.querySelector("blockquote")).toBeTruthy();
    expect(container.querySelector("hr")).toBeTruthy();
    expect(screen.getByRole("link", { name: "link" })).toHaveAttribute(
      "href",
      "https://example.com/"
    );
    expect(container.querySelector("table")).toBeTruthy();
  });
});
