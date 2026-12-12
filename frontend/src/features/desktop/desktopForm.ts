import type { DesktopVariable } from "./api/desktopQueries";

export const BACKEND_KINDS = ["spark", "duckdb", "pyiceberg"] as const;
export type BackendKind = (typeof BACKEND_KINDS)[number];

export const CATALOG_TYPES = ["rest", "sql", "glue", "hive"] as const;

export interface ExtraVariable extends DesktopVariable {
  id: string;
}

let lastExtraVariableId = 0;

export const createExtraVariableId = (): string => {
  lastExtraVariableId += 1;
  return String(lastExtraVariableId);
};

export interface DesktopForm {
  backend: BackendKind;
  sparkRemote: string;
  duckdbRemote: string;
  duckdbToken: string;
  isDuckdbSslDisabled: boolean;
  catalogName: string;
  catalogType: string;
  catalogUri: string;
  catalogWarehouse: string;
  extraVariables: ExtraVariable[];
}

const SPARK_REMOTE = "SPARK_REMOTE";
const DUCKDB_REMOTE = "DUCKDB_REMOTE";
const DUCKDB_TOKEN = "DUCKDB_TOKEN";
const DUCKDB_DISABLE_SSL = "DUCKDB_DISABLE_SSL";
const PYICEBERG_CATALOG_NAME = "PYICEBERG_CATALOG_NAME";
const DEFAULT_CATALOG_NAME = "default";
const DEFAULT_CATALOG_TYPE = "rest";

// PyIceberg reads catalog properties from PYICEBERG_CATALOG__<NAME>__<PROPERTY> variables.
const catalogKey = (catalogName: string, property: string): string =>
  `PYICEBERG_CATALOG__${catalogName.toUpperCase()}__${property}`;

const CATALOG_PROPERTIES = ["TYPE", "URI", "WAREHOUSE"] as const;

const detectBackend = (values: Map<string, string>): BackendKind => {
  if (values.has(DUCKDB_REMOTE)) return "duckdb";
  if (values.has(PYICEBERG_CATALOG_NAME)) return "pyiceberg";
  return "spark";
};

export const formFromVariables = (
  variables: DesktopVariable[],
): DesktopForm => {
  const values = new Map(variables.map(({ key, value }) => [key, value]));
  const catalogName =
    values.get(PYICEBERG_CATALOG_NAME) ?? DEFAULT_CATALOG_NAME;
  const ownedKeys = new Set([
    SPARK_REMOTE,
    DUCKDB_REMOTE,
    DUCKDB_TOKEN,
    DUCKDB_DISABLE_SSL,
    PYICEBERG_CATALOG_NAME,
    ...CATALOG_PROPERTIES.map((property) => catalogKey(catalogName, property)),
  ]);
  const catalogValue = (property: string): string =>
    values.get(catalogKey(catalogName, property)) ?? "";

  return {
    backend: detectBackend(values),
    sparkRemote: values.get(SPARK_REMOTE) ?? "",
    duckdbRemote: values.get(DUCKDB_REMOTE) ?? "",
    duckdbToken: values.get(DUCKDB_TOKEN) ?? "",
    isDuckdbSslDisabled: values.get(DUCKDB_DISABLE_SSL) === "true",
    catalogName,
    catalogType: catalogValue("TYPE") || DEFAULT_CATALOG_TYPE,
    catalogUri: catalogValue("URI"),
    catalogWarehouse: catalogValue("WAREHOUSE"),
    extraVariables: variables
      .filter(({ key }) => !ownedKeys.has(key))
      .map(({ key, value }) => ({ id: createExtraVariableId(), key, value })),
  };
};

const backendVariables = (form: DesktopForm): DesktopVariable[] => {
  if (form.backend === "spark") {
    return [{ key: SPARK_REMOTE, value: form.sparkRemote }];
  }
  if (form.backend === "duckdb") {
    return [
      { key: DUCKDB_REMOTE, value: form.duckdbRemote },
      { key: DUCKDB_TOKEN, value: form.duckdbToken },
      { key: DUCKDB_DISABLE_SSL, value: String(form.isDuckdbSslDisabled) },
    ];
  }
  return [
    { key: PYICEBERG_CATALOG_NAME, value: form.catalogName },
    { key: catalogKey(form.catalogName, "TYPE"), value: form.catalogType },
    { key: catalogKey(form.catalogName, "URI"), value: form.catalogUri },
    {
      key: catalogKey(form.catalogName, "WAREHOUSE"),
      value: form.catalogWarehouse,
    },
  ];
};

export const variablesFromForm = (form: DesktopForm): DesktopVariable[] => [
  ...backendVariables(form).filter(({ value }) => value.trim() !== ""),
  ...form.extraVariables
    .filter(({ key }) => key.trim() !== "")
    .map(({ key, value }) => ({ key: key.trim(), value })),
];
