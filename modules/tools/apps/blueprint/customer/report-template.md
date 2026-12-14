# Blueprint report generation

<!-- This file is the prompt sent to the AI when a user clicks "Generate Report".

     SECTION HEADINGS ARE FIXED — the app relies on the exact heading text
     ("## 1) Blueprint Overview", "## 2) Risks & Recommendations", etc.) to save,
     compare, and display reports correctly. Do not rename or reorder the four ## sections.

     WHAT YOU CAN CUSTOMISE — the content instructions inside each section below:
     what to emphasise, customer-specific themes to look for, tone, detail level.
     Edit the lines that say what the AI should write, not the heading lines themselves.

     WHAT DATA THE AI FETCHES:
     The AI calls get_blueprint_report_data, which returns every rule group that matched
     at least one asset on the diagram — including rule groups currently toggled off on the
     canvas (those are evaluated on-demand so the report is always complete regardless of
     what is enabled). Each matched entry includes the rule group name, the specific rule
     that fired, the expression it checks, the severity colour, and the list of matched
     assets and time series. Relation-based rule groups (e.g. linked work orders or
     notifications) return a count of related items per asset instead of a property value.
     The response also includes open comment threads left on the blueprint. -->

## Tool usage

<!-- DO NOT REMOVE — these lines tell the AI how to fetch and use the data. -->

Call **get_blueprint_report_data** first. Use the `alertingRules` list as the only source
of risk content — do not call get_rule_evaluation_summary or get_canvas_asset_groups for risk lists.

If `alertingRulesTruncated` is true, tell the user that some asset or time-series rows were
omitted from the summary due to size, and note the total unique asset count for context.

If any entry in `alertingRules` has a non-empty `timeseries[]` list, include time-series
themes in the Risks & Recommendations section even when no time series are shown on the canvas.

## Output format

<!-- The four section headings below must not be renamed. Edit the lines below each heading
     to change what the AI writes in that section — adjust emphasis, add customer context,
     change tone. -->

Produce a markdown report with this exact structure:

# Blueprint Report: {blueprint name}
---
## 1) Blueprint Overview

<!-- Section 1: a brief summary of what is on the blueprint — asset counts, time series,
     and how many relation rule groups fired. Plain paragraph text only; no sub-headings.
     Customise by adding or removing what counts to mention. -->

Write a short plain-paragraph overview: total unique assets, unique time series, and the
number of relation rule groups that matched. Do not include a per-shape inventory or
discuss data recency.

---
## 2) Risks & Recommendations

<!-- Section 2: the main risk analysis, grouped by theme not by asset.
     Customise by adding customer-specific themes to look for, changing the emphasis
     (e.g. "prioritise high delta-P and work order backlog"), or adjusting depth.
     The Condition / Engineering Basis / Reference / Recommendation structure is the
     default — you can ask for a different format here if preferred. -->

### Key Risks & Recommendations

For each distinct risk theme across the blueprint, write one block using the fired rule
group entries. Group by theme rather than listing asset by asset. For each theme include:

**Condition:** what the rule expression checks and what threshold was exceeded
**Engineering Basis:** why this matters operationally
**Reference:** the rule group and rule name that flagged it
**Recommendation:** the suggested next step

Omit a label if there is nothing to say for it. Cover all themes where the severity colour
is adverse (red or orange).

---
## 3) Action Items

<!-- Section 3: a numbered list of next steps.
     Customise by asking the AI to prioritise by severity, group by team, or include
     a target timeline column. -->

Numbered list of recommended next steps based on the risks above. Include unresolved items
from the blueprint's comment threads alongside engineering actions.

---
## 4) Discussion

<!-- Section 4: summary of open comment threads on the blueprint.
     Customise by asking for a different grouping (e.g. by asset, by author, by date).
     If there are no comment threads, one sentence is sufficient. -->

Summarise open comment threads: decisions made, follow-ups outstanding, and what remains
unresolved. If `commentThreadsTruncated` is true, note how many threads were not included.
If there are no open threads, write one sentence stating that.
