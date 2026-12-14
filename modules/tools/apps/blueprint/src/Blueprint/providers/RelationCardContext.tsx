import { type FloatingRelationCard, floatingCardAtom } from "@/Blueprint/state";
import type { PropertyBinding } from "@/Blueprint/typings";
import { selectionKeyOf } from "@/Blueprint/utils/floating-card";
import { selectedShapesAtom } from "@/ornate/state";
import type React from "react";
import { createContext, useContext, useMemo } from "react";
import { useRecoilCallback, useRecoilValue } from "recoil";

export type RelationCardState = { isOpen: boolean } & Partial<
  Omit<FloatingRelationCard, "selectionKey">
>;

export type RelationCardContextType = {
  cardState: RelationCardState;
  openRelationCard: (
    assetSpace: string,
    assetExternalId: string,
    relationView: PropertyBinding["relationView"],
    relationLinkProperty: string,
    ruleGroupName?: string,
    assetName?: string
  ) => void;
  closeRelationCard: () => void;
};

const RelationCardContext = createContext<RelationCardContextType | undefined>(undefined);

const CLOSED: RelationCardState = { isOpen: false };

/**
 * The relation card lives in the one floating card slot (`floatingCardAtom`): opening it closes
 * the selected shape's card, and a selection change closes it.
 */
export const RelationCardProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const floating = useRecoilValue(floatingCardAtom);

  const openRelationCard = useRecoilCallback(
    ({ snapshot, set }) =>
      (
        assetSpace: string,
        assetExternalId: string,
        relationView: PropertyBinding["relationView"],
        relationLinkProperty: string,
        ruleGroupName?: string,
        assetName?: string
      ) => {
        const selection = snapshot.getLoadable(selectedShapesAtom).getValue();
        set(floatingCardAtom, {
          kind: "relation",
          card: {
            assetSpace,
            assetExternalId,
            assetName,
            relationView,
            relationLinkProperty,
            ruleGroupName,
            selectionKey: selectionKeyOf(selection),
          },
        });
      },
    []
  );

  const closeRelationCard = useRecoilCallback(
    ({ snapshot, set }) =>
      () => {
        if (snapshot.getLoadable(floatingCardAtom).getValue()?.kind === "relation") {
          set(floatingCardAtom, null);
        }
      },
    []
  );

  const cardState = useMemo<RelationCardState>(() => {
    if (floating?.kind !== "relation") return CLOSED;
    const { selectionKey: _selectionKey, ...card } = floating.card;
    return { isOpen: true, ...card };
  }, [floating]);

  const ctxValue = useMemo(
    () => ({ cardState, openRelationCard, closeRelationCard }),
    [cardState, openRelationCard, closeRelationCard]
  );

  return <RelationCardContext.Provider value={ctxValue}>{children}</RelationCardContext.Provider>;
};

export function useRelationCardContext() {
  const context = useContext(RelationCardContext);
  if (!context) {
    throw new Error("useRelationCardContext must be used within RelationCardProvider");
  }
  return context;
}
