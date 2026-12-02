# Parking lot

- [ ] [plan:2026-12-01_standardize-rca-app-module] Add a WPG-style runtime config node to RCA (`data_modeling/` + `src/app-config/`) so views, agent ids, prompts, and limits come from CDF instead of the bundle
- [ ] [plan:2026-12-01_standardize-rca-app-module] Align RCA icons with WPG (`@tabler/icons-react` → `lucide-react`) — cosmetic, optional
- [ ] [plan:2026-12-01_standardize-rca-app-module] Share one canvas-builder implementation between WPG and RCA instead of two vendored copies
- [ ] [plan:2026-12-01_standardize-rca-app-module] Decide whether to split the `rca-templated-app` branch into several PRs at commit time (total diff exceeds ~500 lines)
- [ ] [plan:2026-12-02_add-rca-config-node] Evidence registry prompt fragments (`rcaPrompt` labels, related-entities prompt line) stay in code; revisit if customers need to change them
- [ ] [plan:2026-12-02_add-rca-config-node] Inject configured view refs into agent prompts at runtime (instead of Toolkit variables only)
- [ ] [plan:2026-12-02_add-rca-config-node] UI or tooling for editing the RCA config node
- [ ] [plan:2026-12-02_add-rca-config-node] Share one `app-config` implementation between WPG and RCA
