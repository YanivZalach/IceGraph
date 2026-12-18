import type { MouseEvent, ReactNode } from "react";
import DockedSplit from "../../../components/DockedSplit";
import PanelIssueNotice from "../../../components/PanelIssueNotice";
import {
  listExpandAllItemIds,
  resolveInspectedItem,
} from "../model/partitionFileGroups";
import type {
  DataFileNode,
  FileTreeViewMode,
  InspectedFileTreeItem,
  PartitionGroup,
  PartitionPathNode,
} from "../types";
import FileTreeContent from "./FileTreeContent";
import FileTreeGroupingBar from "./FileTreeGroupingBar";
import FileTreeInspector from "./FileTreeInspector";
import FileTreeToolbar from "./FileTreeToolbar";

interface FileTreeLayoutProps {
  checkedFileIds: Set<string>;
  checkedFilePaths: string[];
  contentReplacement?: ReactNode;
  errors: string[];
  expandedItemIds: Set<string>;
  groupableFieldNames: string[];
  groupByFields: string[];
  groupCountLabel?: string | undefined;
  inspectedItem: InspectedFileTreeItem | null;
  onClearSelection: () => void;
  onCloseInspector: () => void;
  onCollapseAll: () => void;
  onCollapseMany: (itemIds: string[]) => void;
  onExpandMany: (itemIds: string[]) => void;
  onGroupByChange: (groupByFields: string[]) => void;
  onInspectItem: (item: InspectedFileTreeItem) => void;
  onSearchChange: (search: string) => void;
  onSelectFiles: (files: DataFileNode[]) => void;
  onToggleChecked: (fileId: string) => void;
  onToggleExpanded: (itemId: string) => void;
  onToggleFiles: (files: DataFileNode[]) => void;
  onViewInGraph: (event: MouseEvent<HTMLButtonElement>, fileId: string) => void;
  onViewModeChange: (viewMode: FileTreeViewMode) => void;
  partitionPathNodes: PartitionPathNode[];
  partitions: PartitionGroup[];
  search: string;
  searchLabel: string;
  searchPlaceholder: string;
  settings?: ReactNode;
  viewMode: FileTreeViewMode;
  warnings: string[];
}

const FileTreeLayout = ({
  checkedFileIds,
  checkedFilePaths,
  contentReplacement,
  errors,
  expandedItemIds,
  groupableFieldNames,
  groupByFields,
  groupCountLabel,
  inspectedItem: storedInspectedItem,
  onClearSelection,
  onCloseInspector,
  onCollapseAll,
  onCollapseMany,
  onExpandMany,
  onGroupByChange,
  onInspectItem,
  onSearchChange,
  onSelectFiles,
  onToggleChecked,
  onToggleExpanded,
  onToggleFiles,
  onViewInGraph,
  onViewModeChange,
  partitionPathNodes,
  partitions,
  search,
  searchLabel,
  searchPlaceholder,
  settings,
  viewMode,
  warnings,
}: FileTreeLayoutProps) => {
  const visibleFiles = partitions.flatMap((partition) => partition.files);
  const inspectedItem = resolveInspectedItem(
    storedInspectedItem,
    viewMode,
    partitions,
    partitionPathNodes,
  );

  return (
    <div className="h-graph flex w-full min-h-0 flex-none flex-col overflow-hidden bg-canvas">
      <FileTreeToolbar
        checkedFilePaths={checkedFilePaths}
        fileCount={visibleFiles.length}
        onClearSelection={onClearSelection}
        onCollapseAll={onCollapseAll}
        onExpandAll={() => {
          onExpandMany(
            listExpandAllItemIds(viewMode, partitions, partitionPathNodes),
          );
        }}
        onSearchChange={onSearchChange}
        onSelectAll={() => {
          onSelectFiles(visibleFiles);
        }}
        groupCountLabel={groupCountLabel}
        partitionCount={partitions.length}
        search={search}
        searchLabel={searchLabel}
        searchPlaceholder={searchPlaceholder}
        settings={settings}
      />
      <DockedSplit
        className="min-h-0 flex-1"
        panelDefaultSize="38%"
        main={
          <main className="flex h-full min-h-0 min-w-0 flex-col gap-3 overflow-hidden px-3 py-3 sm:px-8 sm:py-4">
            {errors.length > 0 && (
              <PanelIssueNotice type="error">{errors}</PanelIssueNotice>
            )}
            {warnings.length > 0 && (
              <PanelIssueNotice type="warning">{warnings}</PanelIssueNotice>
            )}
            <FileTreeGroupingBar
              fieldNames={groupableFieldNames}
              groupByFields={groupByFields}
              onGroupByChange={onGroupByChange}
              onViewModeChange={onViewModeChange}
              viewMode={viewMode}
            />
            {contentReplacement ?? (
              <FileTreeContent
                checkedFileIds={checkedFileIds}
                expandedItemIds={expandedItemIds}
                inspectedFileId={
                  inspectedItem?.kind === "file" ? inspectedItem.file.id : null
                }
                inspectedPartitionPathNodeId={
                  inspectedItem?.kind === "partition-path"
                    ? inspectedItem.partitionPathNode.id
                    : null
                }
                inspectedPartitionId={
                  inspectedItem?.kind === "partition"
                    ? inspectedItem.partition.id
                    : null
                }
                onCollapseMany={onCollapseMany}
                onExpandMany={onExpandMany}
                onInspectFile={(file) => {
                  onInspectItem({ file, kind: "file" });
                }}
                onInspectPartitionPathNode={(partitionPathNode) => {
                  onInspectItem({ kind: "partition-path", partitionPathNode });
                }}
                onInspectPartition={(partition) => {
                  onInspectItem({ kind: "partition", partition });
                }}
                onToggleExpanded={onToggleExpanded}
                onToggleChecked={onToggleChecked}
                onToggleFiles={onToggleFiles}
                onViewInGraph={onViewInGraph}
                partitions={partitions}
                partitionPathNodes={partitionPathNodes}
                search={search}
                viewMode={viewMode}
              />
            )}
          </main>
        }
        sidePanel={
          inspectedItem === null ? null : (
            <FileTreeInspector
              inspectedItem={inspectedItem}
              onClose={onCloseInspector}
              onViewInGraph={onViewInGraph}
            />
          )
        }
      />
    </div>
  );
};

export default FileTreeLayout;
