import { describe, expect, it } from "vitest";
import { AppConfigError } from "./errors";

describe(AppConfigError.name, () => {
	it("lists every issue in the message and keeps them on the error", () => {
		const error = new AppConfigError([
			"RCAConfig.a: bad",
			"RCAConfig.b: worse",
		]);

		expect(error.name).toBe("AppConfigError");
		expect(error.issues).toEqual(["RCAConfig.a: bad", "RCAConfig.b: worse"]);
		expect(error.message).toBe(
			"Invalid RCA config:\n- RCAConfig.a: bad\n- RCAConfig.b: worse"
		);
	});
});
