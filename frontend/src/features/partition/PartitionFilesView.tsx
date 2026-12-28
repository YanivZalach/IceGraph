import type { MouseEvent } from "react";
import FileTreeLayout from "../fileTree/components/FileTreeLayout";
import type { FileTreeGraphIndex } from "../fileTree/types";
import type { PartitionFilesSummary } from "./api/partitionFilesSchemas";
import { usePartitionFileGroups } from "./usePartitionFileGroups";
import { usePartitionFilesState } from "./usePartitionFilesState";
import { useViewInPartitionGraph } from "./useViewInPartitionGraph";

interface PartitionFilesViewProps {
  graphIndex: FileTreeGraphIndex;
  summary: PartitionFilesSummary;
}

const PartitionFilesView = ({
  graphIndex,
  summary,
}: PartitionFilesViewProps) => {
  const { viewInGraph } = useViewInPartitionGraph();
  const state = usePartitionFilesState();
  const {
    errors,
    files,
    groupableFieldNames,
    groupByFields,
    partitionPathNodes,
    partitions,
  } = usePartitionFileGroups({
    fileSearch: state.fileSearch,
    graphIndex,
    filters: summary.filters,
    requestedGroupByFields: state.requestedGroupByFields,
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
        .map((file) => file.details.file_path),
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
      errors={errors}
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
