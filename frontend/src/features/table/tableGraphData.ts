import { createContext, useContext } from "react";

import type { GraphData } from "./api/graphSchemas";

export const TableGraphDataContext = createContext<GraphData | null>(null);

export const useTableGraphData = (): GraphData => {
  const tableGraphData = useContext(TableGraphDataContext);
  if (tableGraphData === null) {
    throw new Error("useTableGraphData must be used under its provider");
  }
  return tableGraphData;
};
