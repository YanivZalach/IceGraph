import { buildFileTreeGraphIndex } from "../model/graphIndex";
import { getSnapshotFileResult } from "../model/snapshotLineage";
import {
  getBranches,
  getDisplayedSnapshots,
  selectCurrentSnapshot,
} from "../model/snapshotSelection";
import type { FileTreeContext } from "../schemas";
import type {
  Branch,
  DataFileNode,
  FileTreeGraphIndex,
  SnapshotFileScope,
  SnapshotNode,
} from "../types";

interface UseSnapshotFilesOptions {
  graphData: FileTreeContext;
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
  graphIndex: FileTreeGraphIndex;
  selectedBranchName: string | null;
  warnings: string[];
}

export const useSnapshotFiles = ({
  graphData,
  requestedBranchName,
  requestedSnapshotId,
  scope,
}: UseSnapshotFilesOptions): SnapshotFiles => {
  // The compiler skips a hook that calls no hooks unless it opts in.
  "use memo";
  const graphIndex = buildFileTreeGraphIndex(graphData);
  const branches = getBranches(graphData);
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
    graphIndex,
    selectedBranchName,
    warnings,
  };
};
