import type { MouseEvent } from "react";
import { useViewInGraph } from "../../hooks/useViewInGraph";
import FileTreeLayout from "./components/FileTreeLayout";
import FileTreeViewSettings from "./components/FileTreeViewSettings";
import NoBranchSnapshotsNotice from "./components/NoBranchSnapshotsNotice";
import { buildFileTreeGraphIndex } from "./model/graphIndex";
import {
  getBranches,
  getDisplayedSnapshots,
  selectCurrentSnapshot,
} from "./model/snapshotSelection";
import { getSnapshotFileResult } from "./model/snapshotLineage";
import {
  buildPartitionPathTree,
  groupFilesByPartition,
} from "./model/partitionModel";
import {
  createTablePageSearchMatcher,
  groupPartitionFiles,
  listGroupableFields,
} from "./model/partitionFileGroups";
import type { FileTreeContext } from "./schemas";
import { useFileTreeState } from "./hooks/useFileTreeState";

interface FileTreeViewProps {
  graphData: FileTreeContext;
}

const FileTreeView = ({ graphData }: FileTreeViewProps) => {
  const { viewInGraph } = useViewInGraph();

  const pageState = useFileTreeState();

  const graphIndex = buildFileTreeGraphIndex(graphData);
  const branches = getBranches(graphData);
  const selectedBranchName = branches.some(
    (branch) => branch.name === pageState.requestedBranchName,
  )
    ? pageState.requestedBranchName
    : null;
  const displayedSnapshots = getDisplayedSnapshots(
    graphIndex,
    branches,
    selectedBranchName,
  );
  const currentSnapshotSelection = selectCurrentSnapshot(
    displayedSnapshots,
    pageState.requestedSnapshotId,
  );
  const currentSnapshot = currentSnapshotSelection.snapshot;
  const currentSnapshotId =
    currentSnapshot?.details.snapshot_id ?? currentSnapshot?.id ?? "";
  const snapshotFileResult = getSnapshotFileResult(
    currentSnapshot,
    graphIndex,
    pageState.scope,
  );
  const snapshotFiles = snapshotFileResult.files;
  const groupableFieldNames = listGroupableFields(snapshotFiles, []);
  const isDefaultGrouping = pageState.requestedGroupByFields === null;
  const groupByFields = (
    pageState.requestedGroupByFields ?? groupableFieldNames
  ).filter((fieldName) => groupableFieldNames.includes(fieldName));
  const defaultPartitions = isDefaultGrouping
    ? groupFilesByPartition(snapshotFiles, pageState.search)
    : [];
  const { partitions, partitionPathNodes } = isDefaultGrouping
    ? {
        partitions: defaultPartitions,
        partitionPathNodes: buildPartitionPathTree(defaultPartitions),
      }
    : groupPartitionFiles({
        files: snapshotFiles,
        groupByFields,
        matchesSearch: createTablePageSearchMatcher(pageState.search),
      });
  const checkedFilePaths = [
    ...new Set(
      [...pageState.checkedFileIds].map(
        (id) => graphIndex.nodesById[id]?.details.file_path ?? id,
      ),
    ),
  ];
  const snapshotWarnings = [
    ...new Set([
      ...currentSnapshotSelection.warnings,
      ...snapshotFileResult.warnings,
    ]),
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
      errors={snapshotFileResult.errors}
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
      warnings={snapshotWarnings}
    />
  );
};

export default FileTreeView;
