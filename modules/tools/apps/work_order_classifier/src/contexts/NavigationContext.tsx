import {
	createContext,
	type ReactNode,
	useCallback,
	useContext,
	useMemo,
	useState,
} from "react";

type Page = "chat" | "classifier" | "configuration";

interface NavigationContextType {
	currentPage: Page;
	navigate: (page: Page) => void;
}

const NavigationContext = createContext<NavigationContextType | undefined>(
	undefined
);

export function NavigationProvider({ children }: { children: ReactNode }) {
	const [currentPage, setCurrentPage] = useState<Page>("classifier");

	const navigate = useCallback((page: Page) => {
		setCurrentPage(page);
	}, []);

	const ctxValue = useMemo(
		() => ({ currentPage, navigate }),
		[currentPage, navigate]
	);

	return (
		<NavigationContext.Provider value={ctxValue}>
			{children}
		</NavigationContext.Provider>
	);
}

export function useNavigation() {
	const context = useContext(NavigationContext);
	if (context === undefined) {
		throw new Error("useNavigation must be used within a NavigationProvider");
	}
	return context;
}
