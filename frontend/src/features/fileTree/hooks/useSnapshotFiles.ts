import { getSnapshotFileResult } from "../model/snapshotLineage";
import {
  getBranches,
  getDisplayedSnapshots,
  selectCurrentSnapshot,
} from "../model/snapshotSelection";
import type { TableMetadata } from "../../table/api/metadataSchemas";
import type {
  Branch,
  DataFileNode,
  FileTreeGraphIndex,
  SnapshotFileScope,
  SnapshotNode,
} from "../types";

interface UseSnapshotFilesOptions {
  graphIndex: FileTreeGraphIndex;
  metadata: TableMetadata;
  requestedBranchName: string | null;
  requestedSnapshotId: string | null;
  scope: SnapshotFileScope;
}

interface SnapshotFiles {
  branches: Branch[];
  currentSnapshot: SnapshotNode | undefined;
  displayedSnapshots: SnapshotNode[];
  errors: string[];
  files: DataFileNode[];
  selectedBranchName: string | null;
  warnings: string[];
}

export const useSnapshotFiles = ({
  graphIndex,
  metadata,
  requestedBranchName,
  requestedSnapshotId,
  scope,
}: UseSnapshotFilesOptions): SnapshotFiles => {
  // The compiler skips a hook that calls no hooks unless it opts in.
  "use memo";
  const branches = getBranches(graphIndex.nodes, metadata);
  const selectedBranchName = branches.some(
    (branch) => branch.name === requestedBranchName,
  )
    ? requestedBranchName
    : null;
  const displayedSnapshots = getDisplayedSnapshots(
    graphIndex,
    branches,
    selectedBranchName,
  );
  const currentSnapshotSelection = selectCurrentSnapshot(
    displayedSnapshots,
    requestedSnapshotId,
  );
  const currentSnapshot = currentSnapshotSelection.snapshot;
  const snapshotFileResult = getSnapshotFileResult(
    currentSnapshot,
    graphIndex,
    scope,
  );
  const warnings = [
    ...new Set([
      ...currentSnapshotSelection.warnings,
      ...snapshotFileResult.warnings,
    ]),
  ];

  return {
    branches,
    currentSnapshot,
    displayedSnapshots,
    errors: snapshotFileResult.errors,
    files: snapshotFileResult.files,
    selectedBranchName,
    warnings,
  };
};
