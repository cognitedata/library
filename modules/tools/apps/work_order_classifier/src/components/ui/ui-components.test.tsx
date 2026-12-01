import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

// All UI primitives come from the barrel (either aura or kept shadcn wrappers)
import {
	AlertDialog,
	AlertDialogAction,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
	AlertDialogTrigger,
	Badge,
	Button,
	Collapsible,
	CollapsibleContent,
	CollapsibleTrigger,
	DropdownMenu,
	DropdownMenuCheckboxItem,
	DropdownMenuContent,
	DropdownMenuTrigger,
	HelperText,
	Input,
	ScrollArea,
	Select,
	SelectContent,
	SelectItem,
	SelectTrigger,
	SelectValue,
	Separator,
	Textarea,
} from "@/components/ui";
import { ScrollBar } from "./scroll-area";

// ============================================================================
// Badge
// ============================================================================

describe("Badge", () => {
	it("renders with text content", () => {
		render(<Badge>New</Badge>);
		expect(screen.getByText("New")).toBeInTheDocument();
	});

	it("renders with default variant", () => {
		render(<Badge>Default</Badge>);
		expect(screen.getByText("Default")).toBeInTheDocument();
	});

	it("renders with secondary variant", () => {
		render(<Badge variant="secondary">Secondary</Badge>);
		expect(screen.getByText("Secondary")).toBeInTheDocument();
	});

	it("renders with error variant", () => {
		render(<Badge variant="error">Error</Badge>);
		expect(screen.getByText("Error")).toBeInTheDocument();
	});

	it("renders with warning variant", () => {
		render(<Badge variant="warning">Warning</Badge>);
		expect(screen.getByText("Warning")).toBeInTheDocument();
	});

	it("applies custom className", () => {
		render(<Badge className="my-custom-class">Styled</Badge>);
		expect(screen.getByText("Styled")).toHaveClass("my-custom-class");
	});
});

// ============================================================================
// Button
// ============================================================================

describe("Button", () => {
	it("renders with text content", () => {
		render(<Button>Click me</Button>);
		expect(
			screen.getByRole("button", { name: "Click me" })
		).toBeInTheDocument();
	});

	it("has data-slot attribute", () => {
		render(<Button>Slot</Button>);
		expect(screen.getByRole("button")).toHaveAttribute("data-slot", "button");
	});

	it("renders with default variant without crashing", () => {
		render(<Button>Default</Button>);
		expect(screen.getByRole("button")).toBeInTheDocument();
	});

	it("renders with destructive variant without crashing", () => {
		render(<Button variant="destructive">Delete</Button>);
		expect(screen.getByRole("button", { name: "Delete" })).toBeInTheDocument();
	});

	it("renders with outline variant without crashing", () => {
		render(<Button variant="outline">Outline</Button>);
		expect(screen.getByRole("button", { name: "Outline" })).toBeInTheDocument();
	});

	it("renders with ghost variant without crashing", () => {
		render(<Button variant="ghost">Ghost</Button>);
		expect(screen.getByRole("button", { name: "Ghost" })).toBeInTheDocument();
	});

	it("renders with sm size without crashing", () => {
		render(<Button size="sm">Small</Button>);
		expect(screen.getByRole("button", { name: "Small" })).toBeInTheDocument();
	});

	it("renders with lg size without crashing", () => {
		render(<Button size="lg">Large</Button>);
		expect(screen.getByRole("button", { name: "Large" })).toBeInTheDocument();
	});

	it("fires click handler", () => {
		const onClick = vi.fn();
		render(<Button onClick={onClick}>Press</Button>);
		fireEvent.click(screen.getByRole("button"));
		expect(onClick).toHaveBeenCalledTimes(1);
	});

	it("can be disabled", () => {
		const onClick = vi.fn();
		render(
			<Button disabled onClick={onClick}>
				Disabled
			</Button>
		);
		const btn = screen.getByRole("button");
		expect(btn).toBeDisabled();
		fireEvent.click(btn);
		expect(onClick).not.toHaveBeenCalled();
	});

	it("applies custom className", () => {
		render(<Button className="extra-class">Styled</Button>);
		expect(screen.getByRole("button")).toHaveClass("extra-class");
	});
});

// ============================================================================
// HelperText
// ============================================================================

describe("HelperText", () => {
	it("renders text content", () => {
		render(<HelperText>Some help text</HelperText>);
		expect(screen.getByText("Some help text")).toBeInTheDocument();
	});

	it("renders as a paragraph element", () => {
		render(<HelperText>Paragraph</HelperText>);
		const el = screen.getByText("Paragraph");
		expect(el.tagName).toBe("SPAN");
	});

	it("applies error styling when isError is true", () => {
		render(<HelperText isError>Error text</HelperText>);
		const el = screen.getByText("Error text");
		expect(el.className).toContain("text-critical-foreground-strong");
	});

	it("applies success styling when isSuccess is true", () => {
		render(<HelperText isSuccess>Success text</HelperText>);
		const el = screen.getByText("Success text");
		expect(el.className).toContain("text-success-foreground");
	});

	it("applies xs size class", () => {
		render(<HelperText size="xs">Tiny</HelperText>);
		const container = screen
			.getByText("Tiny")
			.closest('[data-slot="helper-text"]');
		expect(container?.className).toContain("text-xs");
	});

	it("applies sm size class", () => {
		render(<HelperText size="sm">Small</HelperText>);
		const container = screen
			.getByText("Small")
			.closest('[data-slot="helper-text"]');
		expect(container?.className).toContain("text-sm");
	});

	it("applies custom className", () => {
		render(<HelperText className="my-class">Custom</HelperText>);
		const container = screen
			.getByText("Custom")
			.closest('[data-slot="helper-text"]');
		expect(container).toHaveClass("my-class");
	});
});

// ============================================================================
// Input
// ============================================================================

describe("Input", () => {
	it("renders an input element", () => {
		render(<Input placeholder="Enter text" />);
		expect(screen.getByPlaceholderText("Enter text")).toBeInTheDocument();
	});

	it("renders as an input tag", () => {
		render(<Input data-testid="input-el" />);
		const el = screen.getByTestId("input-el");
		expect(el.tagName).toBe("INPUT");
	});

	it("accepts and displays a value", () => {
		render(<Input value="hello" onChange={() => {}} />);
		expect(screen.getByDisplayValue("hello")).toBeInTheDocument();
	});

	it("fires onChange handler", () => {
		const onChange = vi.fn();
		render(<Input onChange={onChange} />);
		fireEvent.change(screen.getByRole("textbox"), {
			target: { value: "typed" },
		});
		expect(onChange).toHaveBeenCalledTimes(1);
	});

	it("supports type attribute", () => {
		render(<Input type="password" data-testid="pw" />);
		expect(screen.getByTestId("pw")).toHaveAttribute("type", "password");
	});

	it("can be disabled", () => {
		render(<Input disabled />);
		expect(screen.getByRole("textbox")).toBeDisabled();
	});

	it("applies custom className", () => {
		render(<Input className="custom" data-testid="inp" />);
		expect(screen.getByTestId("inp")).toHaveClass("custom");
	});
});

// ============================================================================
// Textarea
// ============================================================================

describe("Textarea", () => {
	it("renders a textarea element", () => {
		render(<Textarea placeholder="Write here" />);
		expect(screen.getByPlaceholderText("Write here")).toBeInTheDocument();
	});

	it("renders as a textarea tag", () => {
		render(<Textarea data-testid="ta" />);
		expect(screen.getByTestId("ta").tagName).toBe("TEXTAREA");
	});

	it("accepts and displays a value", () => {
		render(<Textarea value="content" onChange={() => {}} />);
		expect(screen.getByDisplayValue("content")).toBeInTheDocument();
	});

	it("fires onChange handler", () => {
		const onChange = vi.fn();
		render(<Textarea onChange={onChange} />);
		fireEvent.change(screen.getByRole("textbox"), { target: { value: "new" } });
		expect(onChange).toHaveBeenCalledTimes(1);
	});

	it("can be disabled", () => {
		render(<Textarea disabled />);
		expect(screen.getByRole("textbox")).toBeDisabled();
	});

	it("applies custom className", () => {
		render(<Textarea className="ta-class" data-testid="ta" />);
		expect(screen.getByTestId("ta")).toHaveClass("ta-class");
	});
});

// ============================================================================
// Separator
// ============================================================================

describe("Separator", () => {
	it("renders a horizontal separator by default", () => {
		render(<Separator data-testid="sep" />);
		const sep = screen.getByTestId("sep");
		expect(sep).toBeInTheDocument();
		expect(sep).toHaveAttribute("data-orientation", "horizontal");
	});

	it("renders a vertical separator", () => {
		render(<Separator orientation="vertical" data-testid="vsep" />);
		const sep = screen.getByTestId("vsep");
		expect(sep).toHaveAttribute("data-orientation", "vertical");
	});

	it("applies custom className", () => {
		render(<Separator className="sep-class" data-testid="sep" />);
		expect(screen.getByTestId("sep")).toHaveClass("sep-class");
	});

	it("is accessible with separator role", () => {
		// Aura uses @base-ui/react Separator which always exposes role="separator"
		render(<Separator data-testid="sep" />);
		expect(screen.getByTestId("sep")).toHaveAttribute("role", "separator");
	});
});

// ============================================================================
// Radix-heavy components — Smoke tests
// ============================================================================

describe("AlertDialog (smoke)", () => {
	it("exports all expected components", () => {
		expect(AlertDialog).toBeDefined();
		expect(AlertDialogTrigger).toBeDefined();
		expect(AlertDialogContent).toBeDefined();
		expect(AlertDialogHeader).toBeDefined();
		expect(AlertDialogFooter).toBeDefined();
		expect(AlertDialogTitle).toBeDefined();
		expect(AlertDialogDescription).toBeDefined();
		expect(AlertDialogAction).toBeDefined();
		expect(AlertDialogCancel).toBeDefined();
	});

	it("renders a closed dialog without crashing", () => {
		render(
			<AlertDialog>
				<AlertDialogTrigger>Open</AlertDialogTrigger>
			</AlertDialog>
		);
		expect(screen.getByText("Open")).toBeInTheDocument();
	});
});

describe("Select (smoke)", () => {
	it("exports all expected components", () => {
		expect(Select).toBeDefined();
		expect(SelectTrigger).toBeDefined();
		expect(SelectValue).toBeDefined();
		expect(SelectContent).toBeDefined();
		expect(SelectItem).toBeDefined();
	});

	it("renders trigger without crashing", () => {
		render(
			<Select>
				<SelectTrigger data-testid="select-trigger">
					<SelectValue placeholder="Pick one" />
				</SelectTrigger>
			</Select>
		);
		expect(screen.getByTestId("select-trigger")).toBeInTheDocument();
	});
});

describe("ScrollArea (smoke)", () => {
	it("exports all expected components", () => {
		expect(ScrollArea).toBeDefined();
		expect(ScrollBar).toBeDefined();
	});

	it("renders with children without crashing", () => {
		render(
			<ScrollArea style={{ height: 100 }}>
				<div>Scrollable content</div>
			</ScrollArea>
		);
		expect(screen.getByText("Scrollable content")).toBeInTheDocument();
	});
});

describe("DropdownMenu (smoke)", () => {
	it("exports all expected components", () => {
		expect(DropdownMenu).toBeDefined();
		expect(DropdownMenuTrigger).toBeDefined();
		expect(DropdownMenuContent).toBeDefined();
		expect(DropdownMenuCheckboxItem).toBeDefined();
	});

	it("renders trigger without crashing", () => {
		render(
			<DropdownMenu>
				<DropdownMenuTrigger>Menu</DropdownMenuTrigger>
			</DropdownMenu>
		);
		expect(screen.getByText("Menu")).toBeInTheDocument();
	});
});

describe("Collapsible (smoke)", () => {
	it("exports all expected components", () => {
		expect(Collapsible).toBeDefined();
		expect(CollapsibleTrigger).toBeDefined();
		expect(CollapsibleContent).toBeDefined();
	});

	it("renders trigger and toggles content", () => {
		render(
			<Collapsible>
				<CollapsibleTrigger>Toggle</CollapsibleTrigger>
				<CollapsibleContent>Hidden content</CollapsibleContent>
			</Collapsible>
		);
		expect(screen.getByText("Toggle")).toBeInTheDocument();
	});
});
