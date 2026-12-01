import { type ReactNode, useCallback, useMemo, useState } from "react";

import {
	ColorRampThemeContext,
	ColorRampThemeProviderContext,
	type ColorRampThemeProviderDeps,
	type ColorRampThemeViewModel,
	defaultColorRampThemeProviderDeps,
} from "@/hooks/useColorRampTheme";
import { COLOR_RAMP_OPTIONS, type ColorRampId } from "@/lib/colorRampTheme";

export function ColorRampThemeProvider({
	children,
	deps,
}: {
	children: ReactNode;
	deps?: Partial<ColorRampThemeProviderDeps>;
}) {
	const {
		bootstrapColorRampTheme,
		applyColorRampToDocument,
		persistColorRampId,
	} = {
		...defaultColorRampThemeProviderDeps,
		...deps,
	};

	const [colorRampId, setColorRampIdState] = useState<ColorRampId>(() =>
		bootstrapColorRampTheme()
	);

	const setColorRampId = useCallback(
		(rampId: ColorRampId) => {
			setColorRampIdState(rampId);
			applyColorRampToDocument(rampId);
			persistColorRampId(rampId);
		},
		[applyColorRampToDocument, persistColorRampId]
	);

	const value = useMemo<ColorRampThemeViewModel>(
		() => ({
			colorRampId,
			options: COLOR_RAMP_OPTIONS,
			setColorRampId,
		}),
		[colorRampId, setColorRampId]
	);

	return (
		<ColorRampThemeProviderContext.Provider
			value={{
				bootstrapColorRampTheme,
				applyColorRampToDocument,
				persistColorRampId,
			}}
		>
			<ColorRampThemeContext.Provider value={value}>
				{children}
			</ColorRampThemeContext.Provider>
		</ColorRampThemeProviderContext.Provider>
	);
}
