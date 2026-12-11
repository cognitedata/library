import { useCallback, useEffect, useMemo, useState } from "react";
import { useI18n } from "@/shared/i18n";
import {
  loadNavState,
  type PersistedDataCatalogSubView,
  saveNavState,
} from "@/shared/nav-persistence";
import { DataCatalogOverview } from "./DataCatalogOverview";
import { DocLookup } from "./doc-lookup/DocLookup";
import { Properties } from "./Properties";
import { DataModelVersions } from "./versioning/DataModelVersions";
import { ViewVersions } from "./versioning/ViewVersions";

function isDataCatalogSubView(v: unknown): v is PersistedDataCatalogSubView {
  return (
    v === "overview" ||
    v === "propertyExplorer" ||
    v === "dataModelVersions" ||
    v === "viewVersions" ||
    v === "docLookup"
  );
}

function readInitialDataCatalogSubView(): PersistedDataCatalogSubView {
  const { dataCatalogSubView, versioningSubView } = loadNavState();
  if (isDataCatalogSubView(dataCatalogSubView)) return dataCatalogSubView;
  if (versioningSubView === "viewVersions" || versioningSubView === "dataModelVersions") {
    return versioningSubView;
  }
  return "overview";
}

export function DataCatalog() {
  const { t } = useI18n();
  const initialTab = useMemo(() => readInitialDataCatalogSubView(), []);
  const [tab, setTab] = useState<PersistedDataCatalogSubView>(initialTab);
  const [mountedTabs, setMountedTabs] = useState(
    () => new Set<PersistedDataCatalogSubView>([initialTab])
  );

  useEffect(() => {
    setMountedTabs((prev) => {
      if (prev.has(tab)) return prev;
      const next = new Set(prev);
      next.add(tab);
      return next;
    });
  }, [tab]);

  const selectTab = useCallback((next: PersistedDataCatalogSubView) => {
    setTab(next);
    saveNavState({ dataCatalogSubView: next });
  }, []);

  return (
    <section className="flex flex-col gap-4">
      <header className="flex flex-col gap-1">
        <h2 className="text-2xl font-semibold text-slate-900">{t("dataCatalog.title")}</h2>
        <p className="text-sm text-slate-500">{t("dataCatalog.sectionSubtitle")}</p>
      </header>
      <nav
        className="flex flex-wrap gap-2 border-b border-slate-200 pb-3"
        aria-label={t("dataCatalog.subNavAria")}
      >
        <button
          type="button"
          onClick={() => selectTab("overview")}
          className={`cursor-pointer rounded-md px-4 py-2 text-sm font-medium transition ${
            tab === "overview"
              ? "bg-slate-900 text-white"
              : "border border-slate-200 bg-white text-slate-700 hover:bg-slate-50"
          }`}
        >
          {t("dataCatalog.subnav.overview")}
        </button>
        <button
          type="button"
          onClick={() => selectTab("propertyExplorer")}
          className={`cursor-pointer rounded-md px-4 py-2 text-sm font-medium transition ${
            tab === "propertyExplorer"
              ? "bg-slate-900 text-white"
              : "border border-slate-200 bg-white text-slate-700 hover:bg-slate-50"
          }`}
        >
          {t("dataCatalog.subnav.propertyExplorer")}
        </button>
        <button
          type="button"
          onClick={() => selectTab("dataModelVersions")}
          className={`cursor-pointer rounded-md px-4 py-2 text-sm font-medium transition ${
            tab === "dataModelVersions"
              ? "bg-slate-900 text-white"
              : "border border-slate-200 bg-white text-slate-700 hover:bg-slate-50"
          }`}
        >
          {t("dataCatalog.subnav.dataModelVersions")}
        </button>
        <button
          type="button"
          onClick={() => selectTab("viewVersions")}
          className={`cursor-pointer rounded-md px-4 py-2 text-sm font-medium transition ${
            tab === "viewVersions"
              ? "bg-slate-900 text-white"
              : "border border-slate-200 bg-white text-slate-700 hover:bg-slate-50"
          }`}
        >
          {t("dataCatalog.subnav.viewVersions")}
        </button>
        <button
          type="button"
          onClick={() => selectTab("docLookup")}
          className={`cursor-pointer rounded-md px-4 py-2 text-sm font-medium transition ${
            tab === "docLookup"
              ? "bg-slate-900 text-white"
              : "border border-slate-200 bg-white text-slate-700 hover:bg-slate-50"
          }`}
        >
          {t("dataCatalog.subnav.docLookup")}
        </button>
      </nav>
      {mountedTabs.has("overview") ? (
        <div className={tab === "overview" ? undefined : "hidden"}>
          <DataCatalogOverview />
        </div>
      ) : null}
      {mountedTabs.has("propertyExplorer") ? (
        <div className={tab === "propertyExplorer" ? undefined : "hidden"}>
          <Properties />
        </div>
      ) : null}
      {mountedTabs.has("dataModelVersions") ? (
        <div className={tab === "dataModelVersions" ? undefined : "hidden"}>
          <DataModelVersions />
        </div>
      ) : null}
      {mountedTabs.has("viewVersions") ? (
        <div className={tab === "viewVersions" ? undefined : "hidden"}>
          <ViewVersions />
        </div>
      ) : null}
      {mountedTabs.has("docLookup") ? (
        <div className={tab === "docLookup" ? undefined : "hidden"}>
          <DocLookup />
        </div>
      ) : null}
    </section>
  );
}
