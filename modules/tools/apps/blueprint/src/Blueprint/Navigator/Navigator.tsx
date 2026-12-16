import { Button, Flex, Icon, Input } from "@cognite/cogs.js";
import { useRecoilState } from "recoil";
import styled from "styled-components";

import { useDebounce } from "@/Blueprint/hooks/useDebounce";

import { SearchNavigator } from "./SearchNavigator";
import { Selector } from "./Selector";
import { NavigatorWrapper } from "./elements";
import { navigatorSearchStringAtom } from "./state";
import type { NavigatorProps } from "./types";

const SEARCH_STRING_DEBOUNCE_MS = 100;

const SearchInputWrap = styled.div<{ $hasClear?: boolean }>`
  position: relative;
  width: 100%;

  input {
    padding-right: ${({ $hasClear }) => ($hasClear ? "36px" : undefined)};
  }
`;

const ClearSearchButton = styled(Button)`
  position: absolute;
  right: 4px;
  top: 50%;
  transform: translateY(-50%);
  padding: 4px !important;
  min-width: 28px;
  min-height: 28px;
`;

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
    <NavigatorWrapper>
      <Flex style={{ padding: 16, flexShrink: 0 }} gap={8}>
        <SearchInputWrap $hasClear={searchString.length > 0}>
          <Input
            fullWidth
            icon="Search"
            value={searchString}
            placeholder="Search.."
            onChange={(e) => setSearchString(e.target.value)}
          />
          {searchString.length > 0 ? (
            <ClearSearchButton
              type="ghost"
              size="small"
              aria-label="Clear search"
              title="Clear search"
              onClick={() => setSearchString("")}
            >
              <Icon type="Close" size={16} />
            </ClearSearchButton>
          ) : null}
        </SearchInputWrap>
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
    </NavigatorWrapper>
  );
};
