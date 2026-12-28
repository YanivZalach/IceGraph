import type { MouseEvent } from "react";
import { useViewInGraph } from "../../hooks/useViewInGraph";
import FileTreeLayout from "./components/FileTreeLayout";
import FileTreeViewSettings from "./components/FileTreeViewSettings";
import NoBranchSnapshotsNotice from "./components/NoBranchSnapshotsNotice";
import type { TableMetadata } from "../table/api/metadataSchemas";
import { useFileGroups } from "./hooks/useFileGroups";
import { useFileTreeState } from "./hooks/useFileTreeState";
import { useSnapshotFiles } from "./hooks/useSnapshotFiles";
import type { FileTreeGraphIndex } from "./types";

interface FileTreeViewProps {
  graphIndex: FileTreeGraphIndex;
  metadata: TableMetadata;
}

const FileTreeView = ({ graphIndex, metadata }: FileTreeViewProps) => {
  const { viewInGraph } = useViewInGraph();

  const pageState = useFileTreeState();

  const {
    branches,
    currentSnapshot,
    displayedSnapshots,
    errors,
    files,
    selectedBranchName,
    warnings,
  } = useSnapshotFiles({
    graphIndex,
    metadata,
    requestedBranchName: pageState.requestedBranchName,
    requestedSnapshotId: pageState.requestedSnapshotId,
    scope: pageState.scope,
  });
  const currentSnapshotId =
    currentSnapshot?.snapshotId ?? currentSnapshot?.id ?? "";
  const {
    groupableFieldNames,
    groupByFields,
    isDefaultGrouping,
    partitionPathNodes,
    partitions,
  } = useFileGroups({
    files,
    requestedGroupByFields: pageState.requestedGroupByFields,
    search: pageState.search,
  });
  const checkedFilePaths = [
    ...new Set(
      [...pageState.checkedFileIds].map(
        (id) => graphIndex.nodesById[id]?.details.file_path ?? id,
      ),
    ),
  ];

  const handleViewInGraph = (
    event: MouseEvent<HTMLButtonElement>,
    fileId: string,
  ) => {
    viewInGraph(event, fileId);
  };

  const handleGroupByChange = (nextFields: string[]) => {
    const isDefaultSelection =
      nextFields.length > 0 &&
      nextFields.length === groupableFieldNames.length &&
      nextFields.every(
        (fieldName, index) => fieldName === groupableFieldNames[index],
      );
    pageState.setGroupByFields(isDefaultSelection ? null : nextFields);
  };

  return (
    <FileTreeLayout
      checkedFileIds={pageState.checkedFileIds}
      checkedFilePaths={checkedFilePaths}
      contentReplacement={
        currentSnapshot === undefined ? (
          <NoBranchSnapshotsNotice branchName={selectedBranchName} />
        ) : undefined
      }
      errors={errors}
      expandedItemIds={pageState.expandedItemIds}
      groupableFieldNames={groupableFieldNames}
      groupByFields={groupByFields}
      groupCountLabel={isDefaultGrouping ? "partitions" : "groups"}
      inspectedItem={pageState.inspectedItem}
      onClearSelection={() => {
        pageState.selectFiles([]);
      }}
      onCloseInspector={pageState.closeInspector}
      onCollapseAll={pageState.collapseAll}
      onCollapseMany={pageState.collapseMany}
      onExpandMany={pageState.expandItems}
      onGroupByChange={handleGroupByChange}
      onInspectItem={pageState.inspectItem}
      onSearchChange={pageState.setSearch}
      onSelectFiles={pageState.selectFiles}
      onToggleChecked={pageState.toggleChecked}
      onToggleExpanded={pageState.toggleExpanded}
      onToggleFiles={pageState.toggleFiles}
      onViewInGraph={handleViewInGraph}
      onViewModeChange={pageState.setViewMode}
      partitionPathNodes={partitionPathNodes}
      partitions={partitions}
      search={pageState.search}
      searchLabel="Search partitions"
      searchPlaceholder="Search partitions..."
      settings={
        <FileTreeViewSettings
          branches={branches}
          currentSnapshotId={currentSnapshotId}
          onBranchChange={pageState.setBranch}
          onScopeChange={pageState.setScope}
          onSnapshotChange={pageState.setSnapshot}
          scope={pageState.scope}
          selectedBranchName={selectedBranchName}
          snapshots={displayedSnapshots}
        />
      }
      viewMode={pageState.viewMode}
      warnings={warnings}
    />
  );
};

export default FileTreeView;
