import { useState, type ReactNode } from "react";
import {
  PartitionFilesSelectionContext,
  type PartitionFilesExpansion,
  type PartitionFilesInspection,
} from "../partitionFilesSelection";

interface PartitionFilesSelectionProviderProps {
  children: ReactNode;
}

// Lives above the partition pages, so opening a file in Graph and returning keeps the selection.
const PartitionFilesSelectionProvider = ({
  children,
}: PartitionFilesSelectionProviderProps) => {
  const [checkedFileIds, setCheckedFileIds] = useState(new Set<string>());
  const [expansion, setExpansion] = useState<PartitionFilesExpansion | null>(
    null,
  );
  const [inspection, setInspection] = useState<PartitionFilesInspection | null>(
    null,
  );

  return (
    <PartitionFilesSelectionContext.Provider
      value={{
        checkedFileIds,
        setCheckedFileIds,
        expansion,
        setExpansion,
        inspection,
        setInspection,
      }}
    >
      {children}
    </PartitionFilesSelectionContext.Provider>
  );
};

export default PartitionFilesSelectionProvider;
