import { createContext, useContext } from "react";
import type { TableMetadata } from "../table/api/metadataSchemas";
import type { PartitionFiles } from "./api/partitionFilesSchemas";

export interface PartitionData {
  partitionFiles: PartitionFiles;
  metadata: TableMetadata;
}

export const PartitionDataContext = createContext<PartitionData | null>(null);

export const usePartitionData = (): PartitionData => {
  const partitionData = useContext(PartitionDataContext);
  if (partitionData === null) {
    throw new Error("usePartitionData must be used under its provider");
  }
  return partitionData;
};
