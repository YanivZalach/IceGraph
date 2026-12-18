import type {
  DataFileNode,
  FileTreeViewMode,
  InspectedFileTreeItem,
  PartitionGroup,
  PartitionPathNode,
  PartitionPathSegment,
} from "../types";
import {
  formatPartitionFieldLabel,
  formatPartitionLabel,
} from "../../table/partitionLabel";
import {
  buildPartitionPathTree,
  getAllPartitionPathNodeIds,
} from "./partitionModel";

const MATCHED_FILES_LABEL = "Matched files";
const UNDECIDED_FILES_LABEL = "Undecided files";
const UNPARTITIONED_NAME = "(unpartitioned)";
const ALL_FILES_SEGMENT: PartitionPathSegment = {
  key: "All files",
  label: "All files",
};

const groupSegment = (
  file: DataFileNode,
  fieldName: string,
): PartitionPathSegment => {
  for (const field of file.details.partition ?? []) {
    if (field.name === fieldName) {
      return {
        key: JSON.stringify([field.name, field.value]),
        label: formatPartitionFieldLabel(field),
      };
    }
  }
  return {
    key: JSON.stringify([fieldName]),
    label: `${fieldName}: not in spec`,
  };
};

const formatGroupName = (segments: PartitionPathSegment[]): string => {
  const labelSegments =
    segments[0]?.key === MATCHED_FILES_LABEL && segments.length > 1
      ? segments.slice(1)
      : segments;
  return labelSegments.map((segment) => segment.label).join(" / ");
};

export const getPartitionMatchLabel = (file: DataFileNode): string =>
  file.details.partition_match === "undecided"
    ? UNDECIDED_FILES_LABEL
    : MATCHED_FILES_LABEL;

export const createPartitionPageSearchMatcher = (search: string) => {
  const normalizedSearch = search.trim().toLowerCase();
  return (file: DataFileNode): boolean =>
    normalizedSearch === "" ||
    [file.id, formatPartitionLabel(file.details.partition ?? [])].some((text) =>
      text.toLowerCase().includes(normalizedSearch),
    );
};

export const createTablePageSearchMatcher = (search: string) => {
  const normalizedSearch = search.trim().toLowerCase();
  return (file: DataFileNode): boolean =>
    normalizedSearch === "" ||
    (file.details.partition === undefined
      ? UNPARTITIONED_NAME
      : formatPartitionLabel(file.details.partition)
    )
      .toLowerCase()
      .includes(normalizedSearch);
};

export interface PartitionFileGroups {
  partitions: PartitionGroup[];
  partitionPathNodes: PartitionPathNode[];
}

interface GroupPartitionFilesOptions {
  files: DataFileNode[];
  getRootLabel?: (file: DataFileNode) => string;
  groupByFields: string[];
  matchesSearch: (file: DataFileNode) => boolean;
}

export const groupPartitionFiles = ({
  files,
  getRootLabel,
  groupByFields,
  matchesSearch,
}: GroupPartitionFilesOptions): PartitionFileGroups => {
  const groupsByKey = new Map<string, PartitionGroup>();
  for (const file of files) {
    if (!matchesSearch(file)) continue;
    const fieldSegments = groupByFields.map((fieldName) =>
      groupSegment(file, fieldName),
    );
    const rootLabel = getRootLabel?.(file);
    const rootSegments =
      rootLabel === undefined ? [] : [{ key: rootLabel, label: rootLabel }];
    const allSegments = [...rootSegments, ...fieldSegments];
    const segments =
      allSegments.length === 0 ? [ALL_FILES_SEGMENT] : allSegments;
    const key = JSON.stringify(segments.map((segment) => segment.key));
    const existingGroup = groupsByKey.get(key);
    if (existingGroup === undefined) {
      groupsByKey.set(key, {
        files: [file],
        id: `partition:${key}`,
        name: formatGroupName(segments),
        segments,
      });
    } else {
      existingGroup.files.push(file);
    }
  }
  const partitions = [...groupsByKey.values()].sort(
    (first, second) =>
      Number(second.segments[0]?.key === MATCHED_FILES_LABEL) -
        Number(first.segments[0]?.key === MATCHED_FILES_LABEL) ||
      second.name.localeCompare(first.name),
  );
  return {
    partitions,
    partitionPathNodes: buildPartitionPathTree(partitions).sort(
      (first, second) =>
        Number(second.label === MATCHED_FILES_LABEL) -
        Number(first.label === MATCHED_FILES_LABEL),
    ),
  };
};

export const listExpandAllItemIds = (
  viewMode: FileTreeViewMode,
  partitions: PartitionGroup[],
  partitionPathNodes: PartitionPathNode[],
): string[] =>
  viewMode === "tree"
    ? [
        ...getAllPartitionPathNodeIds(partitionPathNodes),
        ...partitions
          .filter(({ name }) => name === UNPARTITIONED_NAME)
          .map(({ id }) => id),
      ]
    : partitions.map(({ id }) => id);

const findPartitionPathNode = (
  nodes: PartitionPathNode[],
  id: string,
): PartitionPathNode | null => {
  for (const node of nodes) {
    if (node.id === id) return node;
    const descendant = findPartitionPathNode(node.children, id);
    if (descendant !== null) return descendant;
  }
  return null;
};

export const resolveInspectedItem = (
  inspectedItem: InspectedFileTreeItem | null,
  viewMode: FileTreeViewMode,
  partitions: PartitionGroup[],
  partitionPathNodes: PartitionPathNode[],
): InspectedFileTreeItem | null => {
  if (inspectedItem === null || inspectedItem.kind === "file") {
    return inspectedItem;
  }
  if (inspectedItem.kind === "partition") {
    const { id } = inspectedItem.partition;
    for (const partition of partitions) {
      if (partition.id !== id) continue;
      if (viewMode === "tree" && partition.name !== UNPARTITIONED_NAME) {
        return null;
      }
      return { kind: "partition", partition };
    }
    return null;
  }
  if (viewMode !== "tree") return null;
  const partitionPathNode = findPartitionPathNode(
    partitionPathNodes,
    inspectedItem.partitionPathNode.id,
  );
  return partitionPathNode === null
    ? null
    : { kind: "partition-path", partitionPathNode };
};

export const listGroupableFields = (
  files: DataFileNode[],
  filteredFieldNames: string[],
): string[] => {
  const fieldNames = new Set<string>();
  for (const file of files) {
    for (const field of file.details.partition ?? []) {
      if (!filteredFieldNames.includes(field.name)) fieldNames.add(field.name);
    }
  }
  return [...fieldNames];
};
