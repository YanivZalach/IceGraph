import { localizeTimestamp } from "../../../shared/lib/localizeTimestamps";
import type {
  IcebergInteger,
  TableMetadata,
} from "../../table/api/metadataSchemas";
import {
  isMetadataNode,
  type TableGraphNode,
} from "../../table/tableGraphNodes";
import type { Branch, FileTreeGraphIndex, SnapshotNode } from "../types";
import { getTimestampSortValue } from "./graphIndex";

interface BranchReference {
  "snapshot-id": IcebergInteger;
  type: string;
}

interface VersionedBranch extends Branch {
  timestamp: number;
}

interface CurrentSnapshotSelection {
  snapshot: SnapshotNode | undefined;
  warnings: string[];
}

export const getBranches = (
  nodes: TableGraphNode[],
  metadata: TableMetadata,
): Branch[] => {
  const branchesByName = new Map<string, VersionedBranch>();
  const recordBranch = (
    name: string,
    reference: BranchReference,
    timestamp: number,
  ) => {
    if (reference.type !== "branch") return;
    const existing = branchesByName.get(name);
    if (existing !== undefined && existing.timestamp > timestamp) return;
    branchesByName.set(name, {
      headSnapshotId: String(reference["snapshot-id"]),
      name,
      timestamp,
    });
  };

  for (const node of nodes) {
    if (!isMetadataNode(node)) continue;
    for (const { name, type, snapshotId } of node.refs) {
      recordBranch(
        name,
        { type, "snapshot-id": snapshotId },
        getTimestampSortValue(node),
      );
    }
  }
  for (const [name, reference] of Object.entries(metadata.refs ?? {})) {
    recordBranch(name, reference, Number.POSITIVE_INFINITY);
  }

  return [...branchesByName.values()]
    .map(({ headSnapshotId, name }) => ({ headSnapshotId, name }))
    .sort((first, second) => first.name.localeCompare(second.name));
};

export const getDisplayedSnapshots = (
  graphIndex: FileTreeGraphIndex,
  branches: Branch[],
  selectedBranchName: string | null,
): SnapshotNode[] => {
  if (selectedBranchName === null) return graphIndex.snapshots;
  const branch = branches.find(({ name }) => name === selectedBranchName);
  if (branch === undefined) return graphIndex.snapshots;

  const branchSnapshots: SnapshotNode[] = [];
  const visitedSnapshotIds = new Set<string>();
  let currentSnapshotId: string | null | undefined = branch.headSnapshotId;
  while (
    currentSnapshotId != null &&
    !visitedSnapshotIds.has(currentSnapshotId)
  ) {
    visitedSnapshotIds.add(currentSnapshotId);
    const snapshot: SnapshotNode | undefined =
      graphIndex.snapshotsBySnapshotId[currentSnapshotId];
    if (snapshot === undefined) break;
    branchSnapshots.push(snapshot);
    currentSnapshotId = snapshot.parentSnapshotId;
  }
  return branchSnapshots.reverse();
};

export const selectCurrentSnapshot = (
  snapshots: SnapshotNode[],
  requestedSnapshotId: string | null,
): CurrentSnapshotSelection => {
  if (requestedSnapshotId !== null) {
    const requestedSnapshot = snapshots.find(
      (snapshot) =>
        (snapshot.snapshotId ?? snapshot.id) === requestedSnapshotId,
    );
    if (requestedSnapshot !== undefined) {
      return { snapshot: requestedSnapshot, warnings: [] };
    }
  }

  const latestSnapshot = snapshots.at(-1);
  if (requestedSnapshotId === null || latestSnapshot === undefined) {
    return { snapshot: latestSnapshot, warnings: [] };
  }
  const latestSnapshotId = latestSnapshot.snapshotId ?? latestSnapshot.id;
  return {
    snapshot: latestSnapshot,
    warnings: [
      `Requested snapshot ${requestedSnapshotId} is unavailable in this branch or loaded range. Showing latest snapshot ${latestSnapshotId}.`,
    ],
  };
};

export const formatSnapshotVersion = (
  snapshot: SnapshotNode,
  isLatest: boolean,
): string => {
  const snapshotId = snapshot.snapshotId ?? snapshot.id;
  const rawOperation = snapshot.details.operation_description;
  const operation =
    typeof rawOperation === "string" && rawOperation.trim() !== ""
      ? rawOperation
      : "Snapshot";
  const timestamp = snapshot.details.timestamp;
  const timestampLabel =
    timestamp == null ? "Unknown time" : localizeTimestamp(timestamp);
  return `ID ${snapshotId} · ${operation} · ${timestampLabel}${isLatest ? " · latest" : ""}`;
};
