/**
 * Ambient types for `react-select` (pulled in transitively via @cognite/cogs.js).
 * Avoids adding @types/react-select which conflicts with npm peer resolution in this repo.
 */
declare module "react-select" {
  export interface GroupBase<Option = unknown> {
    readonly label: string;
    readonly options: readonly Option[];
  }

  type StyleFn = (
    base: Record<string, unknown>,
    props?: Record<string, unknown>
  ) => Record<string, unknown>;

  export type StylesConfig<
    Option = unknown,
    _IsMulti extends boolean = boolean,
    _Group extends GroupBase<Option> = GroupBase<Option>,
  > = Partial<{
    control: StyleFn;
    menu: StyleFn;
    menuList: StyleFn;
    option: StyleFn;
  }>;
}
