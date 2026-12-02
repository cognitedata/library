# Coding Standards

## 0. Product Spec (spec-driven development)

This app uses [github/spec-kit](https://github.com/github/spec-kit) for spec-driven development. Specs live under `specs/<NNN>-<feature-name>/spec.md`, one directory per feature.

- To start a new feature, run `/speckit.specify <description>` in Claude Code or Cursor. It generates a properly numbered feature directory and a spec to fill in. Then run `/speckit.clarify` → `/speckit.plan` → `/speckit.tasks` → `/speckit.implement`.
- When user-visible behavior changes in an existing feature, update its `specs/<NNN>-<feature>/spec.md` before or alongside the code change.
- When a feature touches Cognite Data Fusion data, the spec must document existing CDF views read from, new views needed, and spaces used.
- **Adding a data-retrieval evidence type:** follow the registry checklist in [`specs/004-data-retrieval/spec.md` (Registry)](specs/004-data-retrieval/spec.md#registry); see also [README → Adding an evidence type](README.md#adding-an-evidence-type).

---

## 1. Dependency Injection

Inject dependencies via React context (hooks/components) or factory-override pattern (plain functions). Never hard-code dependencies.

### React context

```typescript
const defaultDeps = { useDataSource, useAnalytics };
export type MyHookContextType = typeof defaultDeps;
export const MyHookContext = createContext<MyHookContextType>(defaultDeps);

export function useMyHook() {
	const { useDataSource } = useContext(MyHookContext);
}
```

### Factory overrides

```typescript
type Deps = { serviceFactory: () => SomeService };
const defaultDeps: Deps = { serviceFactory: () => new SomeServiceImpl() };

export const doWork = async (props: Props, overrides?: Partial<Deps>) => {
	const { serviceFactory } = { ...defaultDeps, ...overrides };
};
```

---

## 2. Interface-Based Services

Define an interface; implement with a class. Never reference the concrete class outside its own file.

```typescript
export interface DataService {
	load(): Promise<Data>;
	save(data: Data): Promise<void>;
}

export class ApiDataService implements DataService {
	/* ... */
}
```

---

## 3. ViewModel Pattern

Business logic lives in `use<Name>ViewModel`. Components only render.

```typescript
export function useTodoViewModel(): TodoViewModel {
	const { useTodoStorage, addTodoCommand } = useContext(TodoViewModelContext);
	const storage = useTodoStorage();
	const addTodo = useCallback(
		(text: string) => addTodoCommand(text, storage),
		[storage, addTodoCommand]
	);
	return { todos: storage.listAllTodos(), addTodo };
}

export const TodoView = () => {
	const { todos, addTodo } = useTodoViewModel();
	return (
		<ul>
			{todos.map((t) => (
				<TodoItem key={t.id} todo={t} onAdd={addTodo} />
			))}
		</ul>
	);
};
```

---

## 4. Test-First Development

Write tests before implementation for all non-trivial behavior changes.

### Preferred order

Start with behavior-focused tests so requirements are specified before implementation details:

1. Integration tests (user-visible behavior)
2. Unit tests (isolated module logic)
3. Source files to make tests pass

For bug fixes, start by adding a failing regression test that reproduces the issue.

Every new module with logic (service, hook, component, utility) must include a corresponding `*.test.ts(x)` file in the same changeset.

### Reasonable exceptions

- Bootstrapping/entry files (for example `main.tsx`)
- Generated code
- Trivial pure-markup components with no logic or state

### Test levels in this repo

- **Integration test**: validates behavior across boundaries (for example component + view model + service contract), mocking only external systems such as network APIs.
- **Unit test**: validates one module in isolation (service, hook, utility, or component behavior).

### Minimum expected coverage by file type

| File type | Required test cases |
| --- | --- |
| Service (`*Service.ts`) | Correct request construction; response parsing; error thrown on non-OK status |
| ViewModel hook (`use*ViewModel.ts`) | Loading state; success state with correct derived values; error state |
| Pure utility / helper | Every exported function and all meaningful branches |
| View component | Renders expected content from props; loading/error/empty states where applicable |

### Conventions

- Files: `*.test.ts(x)`; runner: **Vitest**; linter/formatter: **Biome** (tabs, double quotes) + **ESLint** (`aura/no-overriding-styles` only)
- **Quality commands** (run from `modules/tools/apps/root_cause_analysis`):
  ```bash
  npm run type-check
  npm run lint
  npm run lint:aura
  npm run format:check
  npx vitest run --silent --reporter=dot
  ```
  Or for a single test file:
  ```bash
  npx vitest run <path/to/test.ts> --silent --reporter=dot
  ```
- Structure: Arrange / Act / Assert (add explicit comments for longer tests)
- One behavior per test
- Keep helper functions at the bottom of the file
- Prefer dependency/context injection over `vi.mock`; add a short reason when `vi.mock` is unavoidable

### Type-safe mocks

```typescript
// Preferred: vi.fn(() => ...) for consistent behavior
mockContext = { useUserInfo: vi.fn(() => ({ data: mockUser, isFetched: true })) };

// Per-test reconfiguration
mockContext = { useUserInfo: vi.fn() };
vi.mocked(mockContext.useUserInfo).mockReturnValue({ data: undefined, isFetched: true });
```

For full interface mocks, use `assert.fail` on methods the unit under test should never call, or preferably define a narrower interface.

```typescript
mockStorage = {
	list: vi.fn(),
	retrieve: vi.fn(() => {
		assert.fail("Not implemented");
	}),
};
```

### React hook test pattern

```typescript
describe(useMyHook.name, () => {
	let mockContext: MyContextType;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockContext = { useUserInfo: vi.fn(() => ({ data: mockUser })) };
		wrapper = ({ children }) => (
			<MyHookContext.Provider value={mockContext}>{children}</MyHookContext.Provider>
		);
	});

	it("should ...", async () => {
		const { result } = renderHook(() => useMyHook(), { wrapper });
		await act(async () => {
			await result.current.someAction();
		});
		await waitFor(() => expect(result.current.isLoading).toBe(false));
	});
});
```

### Shared mock data

Place reusable factories in `src/__mocks__/` (the default config node fixture is installed for tests via `vitest.setup.ts` from `src/__mocks__/app-config.fixture.json`; use `createMockAppConfig` in `src/__mocks__/app-config.ts` for per-test overrides). Use `.test` TLD for fake URLs (RFC 2606).

---

## 5. TypeScript and Aura Rules

- Never use `any`; prefer `unknown` or explicit strong types
- Never use `as unknown as T`; for partial test doubles use `{ ...defaults, ...overrides } as T`
- Use direct React type imports: `import type { ComponentType, ReactNode } from "react"`
- Import Aura components from per-component subpaths (`@cognite/aura/components/<name>`), not the barrel

```typescript
function createMockWindow(overrides: Partial<Window> = {}): Window {
	return { postMessage: vi.fn(), ...overrides } as Window;
}
```

---

## 6. Commits and pull requests

Use [Conventional Commits v1.0.0](https://www.conventionalcommits.org/en/v1.0.0/).

- Commit in **small, buildable steps** while lint and tests remain green for this repo. Split **unrelated** edits into separate commits before opening a pull request.
- **Subject line:** `type[(scope)][!]: description` — imperative mood, no trailing period, blank line before an optional body. Use `!` before `:` and/or a **`BREAKING CHANGE:`** footer for incompatible changes (full rules in the link above).
- **Types** (pick the narrowest match): `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`. **Scope:** optional short area (`auth`, `chat`, `deps`); omit if it would be vague.
- **Body:** only for non-obvious motivation or behaviour; keep it short and do not repeat the diff. **Footers** (for example `Fixes #123`) when this project tracks issues that way.
- **Pull requests:** title and **Summary** should match the same vocabulary; do not replace conventional commits with only a PR headline.
- Before committing: review **`git status`** and **`git diff`** (including staged); unstage and commit separately if the index mixes unrelated concerns.

---

## 7. CDF Access and Runtime Configuration

- All queries to CDF must go through `cdfTaskRunner` (`@/shared/utils/semaphore`). Batch repeated queries (`list`, `retrieve`, `search`) where possible.
- Read runtime configuration through `useAppConfig()` (in hooks and components) or `resolveAppConfig(override?)` (in plain services and helpers). Never read configuration at module import time.
- Do not add hard-coded view references, property names, agent external IDs, canvas spaces, or record/batch limit literals in TypeScript code. Put deployment data and prompt templates on the `RCAConfig` node (`data_modeling/rca_config.Node.yaml`, `default.config.yaml`, `src/app-config/schema.ts`, and `src/__mocks__/app-config.fixture.json`), and keep `src/app-config/toolkit-drift.test.ts` green.
