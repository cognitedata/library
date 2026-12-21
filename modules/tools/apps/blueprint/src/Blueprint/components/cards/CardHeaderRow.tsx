import { CardDragGrip } from "@/Blueprint/AssetCard/CardDragGrip";
import {
  CardHeader,
  CardHeaderBottomRow,
  CardHeaderClose,
  CardHeaderTopRow,
  CardTitle,
} from "@/Blueprint/AssetCard/elements";
import {
  type CardHeaderActionsProp,
  CardHeaderActionsSlot,
} from "@/Blueprint/components/CardFieldPicker/CardFieldPicker";
import { Button, Tooltip } from "@cognite/cogs.js";
import type { CardDragHandlers } from "./useCardDrag";

export type CardHeaderRowProps = {
  title: string;
  closeAriaLabel: string;
  onClose: () => void;
  dragHandlers: CardDragHandlers;
  headerActions?: CardHeaderActionsProp;
  onChooseFields: () => void;
};

export function CardHeaderRow({
  title,
  closeAriaLabel,
  onClose,
  dragHandlers,
  headerActions,
  onChooseFields,
}: CardHeaderRowProps) {
  return (
    <CardHeader {...dragHandlers}>
      <CardHeaderTopRow>
        <CardDragGrip />
        <CardTitle title={title}>{title}</CardTitle>
        <CardHeaderClose>
          <Tooltip content="Close">
            <Button
              type="ghost"
              size="small"
              aria-label={closeAriaLabel}
              icon="Close"
              onClick={onClose}
            />
          </Tooltip>
        </CardHeaderClose>
      </CardHeaderTopRow>
      <CardHeaderBottomRow>
        <CardHeaderActionsSlot headerActions={headerActions} onChooseFields={onChooseFields} />
      </CardHeaderBottomRow>
    </CardHeader>
  );
}
