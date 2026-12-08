import { Button, ButtonGroup } from "@/components/ui";

export type InputMethod = "manual" | "lookup" | "recent";

const INPUT_METHOD_LABEL: Record<InputMethod, string> = {
	manual: "Enter text",
	lookup: "Lookup by ID",
	recent: "Recent",
};

interface InputMethodToggleProps {
	inputMethod: InputMethod;
	onInputMethodChange: (method: InputMethod) => void;
}

export function InputMethodToggle({
	inputMethod,
	onInputMethodChange,
}: InputMethodToggleProps) {
	return (
		<ButtonGroup aria-label="Input method" className="flex-wrap">
			{(Object.keys(INPUT_METHOD_LABEL) as InputMethod[]).map((method) => (
				<Button
					key={method}
					type="button"
					size="sm"
					variant={inputMethod === method ? "secondary" : "ghost"}
					onClick={() => onInputMethodChange(method)}
					aria-pressed={inputMethod === method}
				>
					{INPUT_METHOD_LABEL[method]}
				</Button>
			))}
		</ButtonGroup>
	);
}
