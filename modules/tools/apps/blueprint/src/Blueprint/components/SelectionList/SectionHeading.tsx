import { Icon, Tooltip } from "@cognite/cogs.js";
import {
  InfoButton,
  SectionHeadingRow,
  SectionHeadingTitleRow,
  SectionMeta,
  SectionTitle,
} from "./selectionListStyles";

export type SectionHeadingProps = {
  title: string;
  meta?: string;
  /** Help text shown in a tooltip next to the title. */
  info?: string;
  infoLabel?: string;
};

export function SectionHeading({ title, meta, info, infoLabel }: SectionHeadingProps) {
  return (
    <SectionHeadingRow>
      <SectionHeadingTitleRow>
        <SectionTitle>{title}</SectionTitle>
        {info && (
          <Tooltip content={info} wrapped maxWidth={320}>
            <InfoButton role="img" aria-label={infoLabel ?? `About ${title}`}>
              <Icon type="Info" size={12} />
            </InfoButton>
          </Tooltip>
        )}
      </SectionHeadingTitleRow>
      {meta && <SectionMeta>{meta}</SectionMeta>}
    </SectionHeadingRow>
  );
}
