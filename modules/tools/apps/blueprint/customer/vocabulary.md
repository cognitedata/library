# Agent vocabulary

<!-- This file teaches the AI assistant your organisation's terminology.
     It is read automatically on startup — no code changes needed.
     Edit this file, commit it on your deployment branch, and redeploy the bundle.

     Leave a section empty if it does not apply to your deployment — the AI works
     without it. Only populate sections where your data needs clarification. -->

## Abbreviations

<!-- Acronyms and shorthand that appear in your CDF data: asset external IDs, property
     values, rule names, and asset descriptions. The AI uses these when interpreting
     user questions and when reading rule group bindings.

     Format: ACRONYM — full expansion — what it represents in your operations

     The definition should include both what the acronym stands for AND enough context
     for the AI to understand how it relates to assets on the P&ID.

     Examples (delete or replace with your own):
     - WO — Work Order — maintenance or inspection request linked to an asset
     - Notification — Alert or task notification raised against an asset in the maintenance system
     - PM — Preventive Maintenance — scheduled maintenance task linked to an asset
     - CM — Corrective Maintenance — unplanned repair or remediation task
-->

## Property rankings

<!-- When a user asks the AI to find the "highest risk" or "most critical" assets for a
     given property, this tells it which direction means worse or more urgent.

     Use the property name exactly as it appears in your rule group bindings — visible
     in the rule editor under "Binding property". The property name is case-sensitive
     and must match the DMS field identifier (e.g. corrosionRate, not "Corrosion Rate").

     The ranking text must describe what HIGHER values mean, since the AI interprets
     all rankings as "higher = more risk/likelihood" internally.

     Format: propertyName — what a higher value indicates

     Examples (delete or replace with your own):
     - corrosionRate — higher values indicate faster metal loss and greater structural risk
     - probabilityOfFailure — higher values mean the asset is more likely to fail
     - remainingLife — higher values mean more time remaining (lower = more urgent)
-->

## Units

<!-- When a property's unit is not stored in CDF alongside the value, add it here so
     the AI appends the correct symbol when reporting measurements.

     Use the property name exactly as it appears in your rule group bindings (same
     case-sensitive DMS field identifier as above).

     Format: propertyName → unit symbol

     Examples (delete or replace with your own):
     - operatingTemp → °C
     - deltaP → bar
     - flowRate → m³/h
     - wallThickness → mm
-->
