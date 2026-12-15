# Run config file examples, one for each data model

A run config file lists the links of a data model to measure and the entities to leave out. The module ships one
complete example for each data model of the Foundation Deployment Pack, in the module's `examples/` folder
(`<org_dir>/modules/dashboards/context_quality/examples/` in the user's project). How a run uses the file is in
`REFERENCE.md`, "Running with a config file" and "Exclusion rules".

| The project uses | Example file | `models[].model` | Add to `metricsSourceSpaces` (step 4) |
|---|---|---|---|
| Cognite Core Data Model: Foundation with no data model module selected | `run-config.cdm.yaml` | `cdf_cdm:CogniteCore:v1` | the instance spaces already asked for in step 4 |
| ISA Manufacturing (`isa_manufacturing_extension`) | `run-config.isa.yaml` | `dm_dom_isa_manufacturing:ISA_Manufacturing_DOM:v1` | `inst_isa_manufacturing` |
| CFIHOS Oil and Gas (`cfihos_oil_and_gas_extension`) | `run-config.cfihos.yaml` | `dm_dom_oil_and_gas:dm_oil_and_gas_domain_model:v1` | `inst_cfihos_oil_and_gas` |

The model lines are the modules' defaults. If the user changed the model's space, external ID or version when they
deployed it, the line in the file must match (ask; do not guess).

## How to use them in the interview

1. **Step 4:** ask which data model the project uses (the table above; none selected means CogniteCore). Add that
   model's instance space to `metricsSourceSpaces`. Without it the function cannot read the entities.
2. **After the first run (step 7), only if the user wants configured links or rules:** show the matching example,
   explain that the dashboard's Configuration page takes the file, and offer to save a copy where the user says
   (for example `<org_dir>/context-quality-run-config.yaml`). Saving it is a **Write**: show the path and get a "yes".
   You cannot upload it for them: the file lives in the user's browser.
3. **The links and the rules in the examples are examples.** The values (`TECO`, `NOCO`, the `sim_` prefix, the dates,
   the maintenance plant) are not the project's. Ask the user for their own links and rules before saving, or tell them
   plainly that they must edit the file before the first run.

## Things that fail a run, or leave a link out

- A link must be a **direct relation** of a view of the model. A property that only lists what points at the view (for
  example `Equipment.timeSeries` in ISA and CFIHOS) is a reverse relation and cannot be measured. A name the model does
  not have fails the run before anything is written.
- A rule can name a view of the file in `appliesTo` only when a link of the file names that view. Otherwise the rule is
  skipped with a warning and the run goes on.
- A rule on a built-in kind (`assets`, `timeSeries`, ...) takes entities out of that kind's own measurement only. It does
  not change the counts of a link of the file: to exclude from a link, name the view in `appliesTo`.
- `cdf build` lists the files in `examples/` as "orphan YAML files". They are not deployed; the warning is harmless.
- The run reads the model's views as the **person who starts it**. The function's own group reads only `cdf_cdm`,
  `cdf_idm` and the module's schema space, so that person needs `dataModelsAcl` read on the model's space
  (`dm_dom_isa_manufacturing` or `dm_dom_oil_and_gas`), and the access listed in step 11. You do not change groups: say who
  must.
