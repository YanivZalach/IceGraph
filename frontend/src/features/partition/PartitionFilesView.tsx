import type { MouseEvent } from "react";
import { useViewInGraph } from "../../hooks/useViewInGraph";
import FileTreeLayout from "../fileTree/components/FileTreeLayout";
import {
  buildFileTreeGraphIndex,
  isDataFileNode,
} from "../fileTree/model/graphIndex";
import {
  createPartitionPageSearchMatcher,
  getPartitionMatchLabel,
  groupPartitionFiles,
  listGroupableFields,
} from "../fileTree/model/partitionFileGroups";
import { getSnapshotFileResult } from "../fileTree/model/snapshotLineage";
import type { FileTreeContext } from "../fileTree/schemas";
import type { PartitionFilesSummary } from "./api/partitionFilesSchemas";
import { usePartitionFilesState } from "./usePartitionFilesState";

interface PartitionFilesViewProps {
  fileTreeContext: FileTreeContext;
  summary: PartitionFilesSummary;
}

const PartitionFilesView = ({
  fileTreeContext,
  summary,
}: PartitionFilesViewProps) => {
  const { viewInGraph } = useViewInGraph("/partition/graph");
  const state = usePartitionFilesState();
  const files = fileTreeContext.nodes.filter(isDataFileNode);
  const graphIndex = buildFileTreeGraphIndex(fileTreeContext);
  const snapshotErrors = getSnapshotFileResult(
    graphIndex.snapshots[0],
    graphIndex,
    "snapshot",
  ).errors;
  const groupableFieldNames = listGroupableFields(
    files,
    summary.filters.map(({ name }) => name),
  );
  const groupByFields = state.requestedGroupByFields.filter((fieldName) =>
    groupableFieldNames.includes(fieldName),
  );
  const { partitions, partitionPathNodes } = groupPartitionFiles({
    files,
    getRootLabel: getPartitionMatchLabel,
    groupByFields,
    matchesSearch: createPartitionPageSearchMatcher(state.fileSearch),
  });
  const expandedItemIds =
    state.expandedItemIds ??
    new Set(
      (state.viewMode === "flat" ? partitions : partitionPathNodes).map(
        (node) => node.id,
      ),
    );
  const checkedFilePaths = [
    ...new Set(
      files
        .filter((file) => state.checkedFileIds.has(file.id))
        .map((file) => file.details.file_path ?? file.id),
    ),
  ];
  const handleViewInGraph = (
    event: MouseEvent<HTMLButtonElement>,
    fileId: string,
  ) => {
    viewInGraph(event, fileId);
  };

  return (
    <FileTreeLayout
      checkedFileIds={state.checkedFileIds}
      checkedFilePaths={checkedFilePaths}
      errors={snapshotErrors}
      expandedItemIds={expandedItemIds}
      groupableFieldNames={groupableFieldNames}
      groupByFields={groupByFields}
      inspectedItem={state.inspectedItem}
      onClearSelection={() => {
        state.selectFiles([]);
      }}
      onCloseInspector={() => {
        state.setInspectedItem(null);
      }}
      onCollapseAll={() => {
        state.setExpandedItemIds(new Set());
      }}
      onCollapseMany={(itemIds) => {
        const nextIds = new Set(expandedItemIds);
        for (const itemId of itemIds) nextIds.delete(itemId);
        state.setExpandedItemIds(nextIds);
      }}
      onExpandMany={(itemIds) => {
        state.setExpandedItemIds(new Set([...expandedItemIds, ...itemIds]));
      }}
      onGroupByChange={state.setGroupByFields}
      onInspectItem={state.setInspectedItem}
      onSearchChange={state.setFileSearch}
      onSelectFiles={state.selectFiles}
      onToggleChecked={state.toggleChecked}
      onToggleExpanded={(itemId) => {
        const nextIds = new Set(expandedItemIds);
        if (nextIds.has(itemId)) nextIds.delete(itemId);
        else nextIds.add(itemId);
        state.setExpandedItemIds(nextIds);
      }}
      onToggleFiles={state.toggleFiles}
      onViewInGraph={handleViewInGraph}
      onViewModeChange={state.setViewMode}
      partitionPathNodes={partitionPathNodes}
      partitions={partitions}
      search={state.fileSearch}
      searchLabel="Search files"
      searchPlaceholder="Search paths or partition values..."
      viewMode={state.viewMode}
      warnings={[]}
    />
  );
};

export default PartitionFilesView;
