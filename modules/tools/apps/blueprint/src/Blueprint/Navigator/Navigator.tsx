import { Button, Flex, Icon, Input } from "@cognite/cogs.js";
import { useRecoilState } from "recoil";

import { useDebounce } from "@/Blueprint/hooks/useDebounce";

import { SearchNavigator } from "./SearchNavigator";
import { Selector } from "./Selector";
import { navigatorSearchStringAtom } from "./state";
import type { NavigatorProps } from "./types";

const SEARCH_STRING_DEBOUNCE_MS = 100;

export const Navigator = ({
  shapes,
  onAddFile,
  canAddDocuments = false,
  onExistingFileClicked,
  onExistingAssetClicked,
  onShapeClicked,
  onOpenPopulateTimeSeries,
  onOpenPopulateDocuments,
}: NavigatorProps) => {
  const [searchString, setSearchString] = useRecoilState(navigatorSearchStringAtom);
  const debouncedSearchString = useDebounce(searchString, SEARCH_STRING_DEBOUNCE_MS);

  return (
    <div className="flex min-h-0 w-full flex-1 flex-col overflow-hidden">
      <Flex className="shrink-0 p-4" gap={8}>
        <div className={`relative w-full ${searchString.length > 0 ? "[&_input]:pr-9" : ""}`}>
          <Input
            fullWidth
            icon="Search"
            value={searchString}
            placeholder="Search.."
            onChange={(e) => setSearchString(e.target.value)}
          />
          {searchString.length > 0 ? (
            <Button
              type="ghost"
              size="small"
              aria-label="Clear search"
              title="Clear search"
              className="!p-1 absolute top-1/2 right-1 min-h-[28px] min-w-[28px] -translate-y-1/2"
              onClick={() => setSearchString("")}
            >
              <Icon type="Close" size={16} />
            </Button>
          ) : null}
        </div>
      </Flex>
      {debouncedSearchString.length > 0 ? (
        <SearchNavigator
          onShapeClicked={onShapeClicked}
          searchString={debouncedSearchString}
          onAddFile={onAddFile}
          canAddDocuments={canAddDocuments}
          onExistingFileClicked={onExistingFileClicked}
          onOpenPopulateTimeSeries={onOpenPopulateTimeSeries}
        />
      ) : (
        <Selector
          shapes={shapes}
          onShapeClicked={onShapeClicked}
          onExistingFileClicked={onExistingFileClicked}
          onExistingAssetClicked={onExistingAssetClicked}
          onOpenPopulateTimeSeries={onOpenPopulateTimeSeries}
          onOpenPopulateDocuments={onOpenPopulateDocuments}
        />
      )}
    </div>
  );
};
