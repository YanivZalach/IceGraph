import { parseUtcDate } from "../../../utils/dateUtils";
import {
  isMetadataNode,
  type TableGraphNode,
} from "../../table/tableGraphNodes";
import type { DataFileNode, FileTreeGraphIndex, SnapshotNode } from "../types";

export const isDataFileNode = (node: TableGraphNode): node is DataFileNode =>
  node.type === "data" ||
  node.type === "position_delete" ||
  node.type === "deletion_vector" ||
  node.type === "equality_delete";

const isSnapshotNode = (node: TableGraphNode): node is SnapshotNode =>
  node.type === "snapshot";

export const getTimestampSortValue = (node: TableGraphNode): number =>
  parseUtcDate(node.details.timestamp)?.getTime() ?? 0;

export const buildFileTreeGraphIndex = (
  nodes: TableGraphNode[],
): FileTreeGraphIndex => {
  const nodesById: Record<string, TableGraphNode> = {};
  for (const node of nodes) nodesById[node.id] = node;

  const snapshots = nodes
    .filter(isSnapshotNode)
    .sort(
      (first, second) =>
        getTimestampSortValue(first) - getTimestampSortValue(second),
    );
  const snapshotsBySnapshotId: Record<string, SnapshotNode> = {};
  for (const snapshot of snapshots) {
    if (snapshot.snapshotId !== null) {
      snapshotsBySnapshotId[snapshot.snapshotId] = snapshot;
    }
  }

  const hasUnreadableHistory = nodes.some(
    (node) =>
      !isMetadataNode(node) &&
      (node.errors.length > 0 ||
        node.childIds.some((childId) => nodesById[childId] === undefined)),
  );

  return {
    hasUnreadableHistory,
    nodes,
    nodesById,
    snapshots,
    snapshotsBySnapshotId,
  };
};
