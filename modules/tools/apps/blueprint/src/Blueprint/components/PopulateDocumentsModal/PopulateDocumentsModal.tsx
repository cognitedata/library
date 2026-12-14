import { BulkSelectHeader } from "@/Blueprint/components/SelectionList/BulkSelectHeader";
import { SectionHeading } from "@/Blueprint/components/SelectionList/SectionHeading";
import {
  Checkbox,
  EmptyHint,
  FilterBar,
  ItemDescription,
  ItemLabel,
  ItemRow,
  ItemText,
  ItemTitle,
  ItemTrailing,
  ListCard,
  ListRows,
  ModalInner,
  SearchInput,
  SectionBlock,
} from "@/Blueprint/components/SelectionList/selectionListStyles";
import { BLUEPRINT_LABEL } from "@/Blueprint/consts/timeSeriesLabel";
import {
  type PopulateDocumentsAssetShape,
  usePopulateDocuments,
} from "@/Blueprint/hooks/usePopulateDocuments";
import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { formatCdmFileCategory } from "@/utils/cdf/cdm-types";
import { Button, Modal } from "@cognite/cogs.js";
import type { FileInfo } from "@cognite/sdk";
import { useCallback, useEffect, useMemo, useState } from "react";

export type PopulateDocumentsModalProps = {
  isOpen: boolean;
  assetShapes?: PopulateDocumentsAssetShape[];
  existingFileExternalIds: Set<string>;
  onClose: () => void;
  onConfirm: (files: FileInfo[]) => void;
};

function fileSubtitle(file: FileInfo): string | undefined {
  const description = (file as FileInfo & { description?: string }).description;
  const category = formatCdmFileCategory(file.metadata?.category);
  const parts = [description, category].filter(Boolean);
  return parts.length > 0 ? parts.join(" · ") : undefined;
}

type FileListSectionProps = {
  title: string;
  files: FileInfo[];
  isLoading: boolean;
  emptyHint: string;
  testId?: string;
  isSelected: (file: FileInfo) => boolean;
  isOnCanvas: (file: FileInfo) => boolean;
  toggleItem: (file: FileInfo) => void;
  selectAll: (files: FileInfo[]) => void;
  deselectAll: (files: FileInfo[]) => void;
};

function FileListSection({
  title,
  files,
  isLoading,
  emptyHint,
  testId,
  isSelected,
  isOnCanvas,
  toggleItem,
  selectAll,
  deselectAll,
}: FileListSectionProps) {
  const selectableFiles = useMemo(() => files.filter((f) => !isOnCanvas(f)), [files, isOnCanvas]);
  const selectedCount = useMemo(
    () => selectableFiles.filter((f) => isSelected(f)).length,
    [selectableFiles, isSelected]
  );
  const allSelected = selectableFiles.length > 0 && selectableFiles.every((f) => isSelected(f));

  const summaryMeta = isLoading
    ? "Loading…"
    : `${files.length} file${files.length === 1 ? "" : "s"}`;

  return (
    <SectionBlock>
      <SectionHeading title={title} meta={summaryMeta} />

      <div data-testid={testId}>
        {isLoading && <EmptyHint>Loading…</EmptyHint>}

        {!isLoading && files.length === 0 && <EmptyHint>{emptyHint}</EmptyHint>}

        {!isLoading && files.length > 0 && (
          <ListCard>
            <BulkSelectHeader
              selectedCount={selectedCount}
              selectableCount={selectableFiles.length}
              allSelected={allSelected}
              isFiltered={false}
              itemNoun={title.toLowerCase()}
              onSelectAll={() => selectAll(selectableFiles)}
              onDeselectAll={() => deselectAll(files)}
            />
            <ListRows>
              {files.map((file) => {
                const onCanvas = isOnCanvas(file);
                const checked = isSelected(file);
                const ext = String(file.externalId ?? file.id);
                const subtitle = fileSubtitle(file);
                return (
                  <ItemRow key={`${title}-${ext}`} $checked={checked} $disabled={onCanvas}>
                    <ItemLabel $disabled={onCanvas}>
                      <Checkbox
                        checked={checked}
                        disabled={onCanvas}
                        onChange={() => toggleItem(file)}
                      />
                      <ItemText>
                        <ItemTitle>{file.name || file.externalId}</ItemTitle>
                        {subtitle ? (
                          <ItemDescription title={subtitle}>{subtitle}</ItemDescription>
                        ) : null}
                      </ItemText>
                    </ItemLabel>
                    {onCanvas ? <ItemTrailing>Already on blueprint</ItemTrailing> : null}
                  </ItemRow>
                );
              })}
            </ListRows>
          </ListCard>
        )}
      </div>
    </SectionBlock>
  );
}

export function PopulateDocumentsModal({
  isOpen,
  assetShapes = [],
  existingFileExternalIds,
  onClose,
  onConfirm,
}: PopulateDocumentsModalProps) {
  const [searchText, setSearchText] = useState("");

  const {
    linkedFiles,
    recentlyUpdatedFiles,
    recentlyAddedFiles,
    files,
    isLoadingLinked,
    isLoadingRecentlyUpdated,
    isLoadingRecentlyAdded,
    isLoading,
    selections,
    isSelected,
    isOnCanvas,
    toggleItem,
    selectAll,
    deselectAll,
    resetSelections,
  } = usePopulateDocuments(existingFileExternalIds, {
    isOpen,
    searchQuery: searchText,
    assetShapes,
  });

  useEffect(() => {
    if (!isOpen) {
      setSearchText("");
      resetSelections();
    }
  }, [isOpen, resetSelections]);

  const hasQuery = searchText.trim().length > 0;
  const selectedCount = selections.length;

  const handleConfirm = useCallback(() => {
    onConfirm(selections);
    onClose();
  }, [onClose, onConfirm, selections]);

  const modalTitle = `Add documents to ${BLUEPRINT_LABEL}`;
  const confirmLabel =
    selectedCount > 0
      ? `Add ${selectedCount} ${selectedCount === 1 ? "document" : "documents"}`
      : `Add to ${BLUEPRINT_LABEL}`;

  return (
    <Modal
      visible={isOpen}
      title={modalTitle}
      onCancel={onClose}
      width={640}
      footer={[
        <Button key="cancel" type="ghost" onClick={onClose}>
          Cancel
        </Button>,
        <DisabledReasonTooltip
          key="confirm"
          reason={selectedCount === 0 && isLoading && "Loading…"}
        >
          <Button type="primary" onClick={handleConfirm} disabled={selectedCount === 0}>
            {confirmLabel}
          </Button>
        </DisabledReasonTooltip>,
      ]}
    >
      <ModalInner>
        <FilterBar>
          <SearchInput
            placeholder="Search documents…"
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
          />
        </FilterBar>

        {!hasQuery && <EmptyHint>Type in the search box to find documents in CDF.</EmptyHint>}

        {!hasQuery && (
          <>
            <FileListSection
              title="Files linked to assets on current Blueprint"
              files={linkedFiles}
              isLoading={isLoadingLinked}
              emptyHint="No files are linked to assets on this Blueprint."
              testId="populate-documents-linked-section"
              isSelected={isSelected}
              isOnCanvas={isOnCanvas}
              toggleItem={toggleItem}
              selectAll={selectAll}
              deselectAll={deselectAll}
            />
            <FileListSection
              title="Recently updated files"
              files={recentlyUpdatedFiles}
              isLoading={isLoadingRecentlyUpdated}
              emptyHint="No recently updated files found."
              testId="populate-documents-recently-updated-section"
              isSelected={isSelected}
              isOnCanvas={isOnCanvas}
              toggleItem={toggleItem}
              selectAll={selectAll}
              deselectAll={deselectAll}
            />
            <FileListSection
              title="Recently added files"
              files={recentlyAddedFiles}
              isLoading={isLoadingRecentlyAdded}
              emptyHint="No recently added files found."
              testId="populate-documents-recently-added-section"
              isSelected={isSelected}
              isOnCanvas={isOnCanvas}
              toggleItem={toggleItem}
              selectAll={selectAll}
              deselectAll={deselectAll}
            />
          </>
        )}

        {hasQuery && (
          <FileListSection
            title="Search results"
            files={files}
            isLoading={isLoading}
            emptyHint="No documents match your search."
            testId="populate-documents-search-section"
            isSelected={isSelected}
            isOnCanvas={isOnCanvas}
            toggleItem={toggleItem}
            selectAll={selectAll}
            deselectAll={deselectAll}
          />
        )}
      </ModalInner>
    </Modal>
  );
}
