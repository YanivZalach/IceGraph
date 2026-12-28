import type { TableGraphNode } from "../table/tableGraphNodes";

export type DataFileType =
  "data" | "position_delete" | "deletion_vector" | "equality_delete";
export type FileTreeViewMode = "flat" | "tree";
export type SnapshotFileScope = "commit" | "snapshot";

export interface DataFileNode extends TableGraphNode {
  type: DataFileType;
}

export interface SnapshotNode extends TableGraphNode {
  type: "snapshot";
}

export interface FileStatistics {
  averageSizeBytes: bigint | number;
  dataFileCount: number;
  dataRowCount: bigint | null;
  deletionVectorCount: number;
  deletionVectorPositionCount: bigint | null;
  equalityDeleteFileCount: number;
  equalityDeleteRecordCount: bigint | null;
  fileCount: number;
  hasCompleteFileSizes: boolean;
  largestSizeBytes: bigint;
  positionDeleteFileCount: number;
  positionDeleteRecordCount: bigint | null;
  smallestSizeBytes: bigint;
  totalSizeBytes: bigint;
}

export interface PartitionPathNode {
  allFiles: DataFileNode[];
  children: PartitionPathNode[];
  directFiles: DataFileNode[];
  id: string;
  label: string;
  path: string;
}

export interface PartitionPathSegment {
  key: string;
  label: string;
}

export interface PartitionGroup {
  files: DataFileNode[];
  id: string;
  name: string;
  segments: PartitionPathSegment[];
}

export interface Branch {
  headSnapshotId: string;
  name: string;
}

export interface FileTreeGraphIndex {
  hasUnreadableHistory: boolean;
  nodes: TableGraphNode[];
  nodesById: Record<string, TableGraphNode>;
  snapshots: SnapshotNode[];
  snapshotsBySnapshotId: Record<string, SnapshotNode>;
}

export type InspectedFileTreeItem =
  | { file: DataFileNode; kind: "file" }
  | { kind: "partition-path"; partitionPathNode: PartitionPathNode }
  | { kind: "partition"; partition: PartitionGroup };
