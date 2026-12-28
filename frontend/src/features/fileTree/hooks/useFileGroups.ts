import {
  createTablePageSearchMatcher,
  groupPartitionFiles,
  listGroupableFields,
  type PartitionFileGroups,
} from "../model/partitionFileGroups";
import {
  buildPartitionPathTree,
  groupFilesByPartition,
} from "../model/partitionModel";
import type { DataFileNode } from "../types";

interface UseFileGroupsOptions {
  files: DataFileNode[];
  requestedGroupByFields: string[] | null;
  search: string;
}

interface FileGroups extends PartitionFileGroups {
  groupableFieldNames: string[];
  groupByFields: string[];
  isDefaultGrouping: boolean;
}

export const useFileGroups = ({
  files,
  requestedGroupByFields,
  search,
}: UseFileGroupsOptions): FileGroups => {
  // The compiler skips a hook that calls no hooks unless it opts in.
  "use memo";
  const groupableFieldNames = listGroupableFields(files, []);
  const isDefaultGrouping = requestedGroupByFields === null;
  const groupByFields = (requestedGroupByFields ?? groupableFieldNames).filter(
    (fieldName) => groupableFieldNames.includes(fieldName),
  );
  const defaultPartitions = isDefaultGrouping
    ? groupFilesByPartition(files, search)
    : [];
  const { partitions, partitionPathNodes } = isDefaultGrouping
    ? {
        partitions: defaultPartitions,
        partitionPathNodes: buildPartitionPathTree(defaultPartitions),
      }
    : groupPartitionFiles({
        files,
        groupByFields,
        matchesSearch: createTablePageSearchMatcher(search),
      });

  return {
    groupableFieldNames,
    groupByFields,
    isDefaultGrouping,
    partitionPathNodes,
    partitions,
  };
};
