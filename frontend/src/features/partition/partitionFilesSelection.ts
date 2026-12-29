import {
  createContext,
  useContext,
  type Dispatch,
  type SetStateAction,
} from "react";
import type { InspectedFileTreeItem } from "../fileTree/types";

export interface PartitionFilesExpansion {
  groupingKey: string;
  itemIds: Set<string>;
}

export interface PartitionFilesInspection {
  groupingKey: string;
  item: InspectedFileTreeItem;
}

interface PartitionFilesSelection {
  checkedFileIds: Set<string>;
  setCheckedFileIds: Dispatch<SetStateAction<Set<string>>>;
  expansion: PartitionFilesExpansion | null;
  setExpansion: Dispatch<SetStateAction<PartitionFilesExpansion | null>>;
  inspection: PartitionFilesInspection | null;
  setInspection: Dispatch<SetStateAction<PartitionFilesInspection | null>>;
}

export const PartitionFilesSelectionContext =
  createContext<PartitionFilesSelection | null>(null);

export const usePartitionFilesSelection = (): PartitionFilesSelection => {
  const selection = useContext(PartitionFilesSelectionContext);
  if (selection === null) {
    throw new Error(
      "usePartitionFilesSelection must be used under its provider",
    );
  }
  return selection;
};
