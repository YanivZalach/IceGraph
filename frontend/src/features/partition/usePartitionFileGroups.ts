import {
  buildFileTreeGraphIndex,
  isDataFileNode,
} from "../fileTree/model/graphIndex";
import {
  createPartitionPageSearchMatcher,
  getPartitionMatchLabel,
  groupPartitionFiles,
  listGroupableFields,
  type PartitionFileGroups,
} from "../fileTree/model/partitionFileGroups";
import { getSnapshotFileResult } from "../fileTree/model/snapshotLineage";
import type { FileTreeContext } from "../fileTree/schemas";
import type { DataFileNode } from "../fileTree/types";
import type { PartitionFilesSummary } from "./api/partitionFilesSchemas";

interface UsePartitionFileGroupsOptions {
  fileSearch: string;
  fileTreeContext: FileTreeContext;
  filters: PartitionFilesSummary["filters"];
  requestedGroupByFields: string[];
}

interface PartitionFilesGroups extends PartitionFileGroups {
  errors: string[];
  files: DataFileNode[];
  groupableFieldNames: string[];
  groupByFields: string[];
}

export const usePartitionFileGroups = ({
  fileSearch,
  fileTreeContext,
  filters,
  requestedGroupByFields,
}: UsePartitionFileGroupsOptions): PartitionFilesGroups => {
  // The compiler skips a hook that calls no hooks unless it opts in.
  "use memo";
  const files = fileTreeContext.nodes.filter(isDataFileNode);
  const graphIndex = buildFileTreeGraphIndex(fileTreeContext);
  const errors = getSnapshotFileResult(
    graphIndex.snapshots[0],
    graphIndex,
    "snapshot",
  ).errors;
  const groupableFieldNames = listGroupableFields(
    files,
    filters.map(({ name }) => name),
  );
  const groupByFields = requestedGroupByFields.filter((fieldName) =>
    groupableFieldNames.includes(fieldName),
  );
  const { partitions, partitionPathNodes } = groupPartitionFiles({
    files,
    getRootLabel: getPartitionMatchLabel,
    groupByFields,
    matchesSearch: createPartitionPageSearchMatcher(fileSearch),
  });

  return {
    errors,
    files,
    groupableFieldNames,
    groupByFields,
    partitionPathNodes,
    partitions,
  };
};
