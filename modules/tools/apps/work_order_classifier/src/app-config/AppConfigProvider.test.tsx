import { fireEvent, render, screen } from "@testing-library/react";
import type { ButtonHTMLAttributes, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import shipped from "../testing/shippedAppConfig.json";
import { AppConfigProvider } from "./AppConfigProvider";
import { AppConfigLoadError } from "./loadAppConfig";
import { clearAppConfig, getAppConfig } from "./runtime";

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({ children }: { children?: ReactNode }) => (
		<div role="alert">{children}</div>
	),
	AlertTitle: ({ children }: { children?: ReactNode }) => <h2>{children}</h2>,
	AlertDescription: ({ children }: { children?: ReactNode }) => (
		<p>{children}</p>
	),
	Button: ({ children, ...props }: ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button type="button" {...props}>
			{children}
		</button>
	),
	Loader: () => <output>Loading</output>,
}));

const { post, harness } = vi.hoisted(() => {
	const post = vi.fn();
	const harness: {
		sdk: { project: string; post: typeof post; get: typeof post } | null;
	} = {
		sdk: { project: "demo", post, get: post },
	};
	return { post, harness };
});

// SDK doubles so tests do not construct CogniteClient.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: () => harness.sdk,
}));

const model = {
	items: [
		{
			externalId: "WOCConfig_SOL",
			views: [
				{ space: "dm_sol_woc_app", externalId: "WOCConfig", version: "v1" },
			],
		},
	],
};

function readyNode() {
	return {
		data: {
			items: [
				{
					properties: {
						dm_sol_woc_app: {
							"WOCConfig/v1": {
								schemaVersion: 1,
								name: "n",
								description: "d",
								...shipped,
							},
						},
					},
				},
			],
		},
		status: 200,
	};
}

describe("AppConfigProvider", () => {
	beforeEach(() => {
		clearAppConfig();
		post.mockReset();
		harness.sdk = { project: "demo", post, get: post };
	});

	it("renders children after the node loads", async () => {
		post.mockImplementation(async (path: string) => {
			if (String(path).includes("datamodels"))
				return { data: model, status: 200 };
			return {
				data: {
					items: [
						{
							properties: {
								dm_sol_woc_app: {
									"WOCConfig/v1": {
										schemaVersion: 1,
										name: "n",
										description: "d",
										...shipped,
									},
								},
							},
						},
					],
				},
				status: 200,
			};
		});
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(await screen.findByText("Ready")).toBeTruthy();
		expect(getAppConfig().agent.name).toBe("Work Order Classifier Helper");
	});

	it("shows a setup error and retries", async () => {
		post.mockResolvedValue({ data: { items: [] }, status: 200 });
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(await screen.findByRole("alert")).toHaveTextContent(
			"Config node was not found"
		);
		post.mockImplementation(async (path: string) => {
			if (String(path).includes("datamodels"))
				return { data: model, status: 200 };
			return {
				data: {
					items: [
						{
							properties: {
								dm_sol_woc_app: {
									"WOCConfig/v1": {
										schemaVersion: 1,
										name: "n",
										description: "d",
										...shipped,
									},
								},
							},
						},
					],
				},
				status: 200,
			};
		});
		fireEvent.click(screen.getByRole("button", { name: "Retry" }));
		expect(await screen.findByText("Ready")).toBeTruthy();
	});

	it.each([
		["no_access", "No access to the config node"],
		["bad_schema", "Config schema is not supported"],
		["bad_section", "Config node is incomplete"],
	] as const)("shows the %s failure title", async (reason, title) => {
		post.mockRejectedValue(new AppConfigLoadError(reason, "details"));
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(await screen.findByRole("alert")).toHaveTextContent(title);
		expect(screen.getByRole("alert")).toHaveTextContent("details");
	});

	it("shows a single alert with only the message on no_access", async () => {
		post.mockRejectedValue(
			new AppConfigLoadError("no_access", "Ask an admin for read access.")
		);
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		await screen.findByRole("alert");
		expect(screen.getAllByRole("alert")).toHaveLength(1);
		expect(screen.getByRole("alert")).toHaveTextContent(
			"Ask an admin for read access."
		);
		expect(screen.getByRole("alert")).not.toHaveTextContent(
			"Deploy the work_order_classifier Toolkit module"
		);
	});

	it("uses the generic title when the failure reason is unknown", async () => {
		const error = new AppConfigLoadError("not_found", "odd failure");
		Object.assign(error, { reason: "other" });
		post.mockRejectedValue(error);
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(await screen.findByRole("alert")).toHaveTextContent(
			"Configuration is unavailable"
		);
	});

	it("reports a thrown Error message", async () => {
		post.mockRejectedValue(new Error("socket closed"));
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(await screen.findByRole("alert")).toHaveTextContent("socket closed");
	});

	it("reports a non-error rejection", async () => {
		post.mockRejectedValue("nope");
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(await screen.findByRole("alert")).toHaveTextContent(
			"Could not load app config."
		);
	});

	it("stays on the loading state when the SDK is missing", () => {
		harness.sdk = null;
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(screen.getByLabelText("Loading configuration")).toBeTruthy();
		expect(screen.queryByText("Ready")).toBeNull();
	});

	it("ignores a load that finishes after unmount", async () => {
		let resolvePost: (value: unknown) => void = () => {};
		post.mockImplementation(
			() =>
				new Promise((resolve) => {
					resolvePost = resolve;
				})
		);
		const view = render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		view.unmount();
		resolvePost({ data: model, status: 200 });
		await Promise.resolve();
		expect(screen.queryByText("Ready")).toBeNull();
	});

	it("ignores a failure that finishes after unmount", async () => {
		let rejectPost: (reason: unknown) => void = () => {};
		post.mockImplementation(
			() =>
				new Promise((_resolve, reject) => {
					rejectPost = reject;
				})
		);
		const view = render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		view.unmount();
		rejectPost(new Error("late"));
		await Promise.resolve();
		expect(screen.queryByRole("alert")).toBeNull();
	});

	it("loads children from a successful node response", async () => {
		post.mockImplementation(async (path: string) => {
			if (String(path).includes("datamodels"))
				return { data: model, status: 200 };
			return readyNode();
		});
		render(
			<AppConfigProvider>
				<div>Ready</div>
			</AppConfigProvider>
		);
		expect(await screen.findByText("Ready")).toBeTruthy();
	});
});
