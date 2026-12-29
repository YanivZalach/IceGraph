import { useNavigate, useSearch } from "@tanstack/react-router";
import type {
  DataFileNode,
  FileTreeViewMode,
  InspectedFileTreeItem,
} from "../fileTree/types";
import {
  formatGroupByFields,
  parseGroupByFields,
} from "../fileTree/model/groupByParameter";
import { usePartitionFilesSelection } from "./partitionFilesSelection";

export const usePartitionFilesState = () => {
  const navigate = useNavigate({ from: "/partition/filetree" });
  const search = useSearch({ from: "/partition/filetree" });
  const requestedGroupByFields =
    parseGroupByFields(search.filetree_group_by) ?? [];
  const viewMode = search.filetree_grouping ?? "tree";
  const fileSearch = search.filetree_search ?? "";
  const {
    checkedFileIds,
    setCheckedFileIds,
    expansion,
    setExpansion,
    inspection,
    setInspection,
  } = usePartitionFilesSelection();
  // Folder ids belong to one grouping, and returning from Graph can change the grouping.
  const groupingKey = `${viewMode}:${search.filetree_group_by ?? ""}`;
  const expandedItemIds =
    expansion?.groupingKey === groupingKey ? expansion.itemIds : null;
  const inspectedItem =
    inspection?.item.kind === "file" || inspection?.groupingKey === groupingKey
      ? inspection.item
      : null;

  const clearInspectedGroup = () => {
    setInspection((current) =>
      current?.item.kind === "file" ? current : null,
    );
  };

  const toggleIds = (ids: Set<string>, itemIds: string[]): Set<string> => {
    const nextIds = new Set(ids);
    for (const itemId of itemIds) {
      if (nextIds.has(itemId)) nextIds.delete(itemId);
      else nextIds.add(itemId);
    }
    return nextIds;
  };

  return {
    checkedFileIds,
    expandedItemIds,
    fileSearch,
    inspectedItem,
    requestedGroupByFields,
    setExpandedItemIds: (itemIds: Set<string>) => {
      setExpansion({ groupingKey, itemIds });
    },
    setInspectedItem: (item: InspectedFileTreeItem | null) => {
      setInspection(item === null ? null : { groupingKey, item });
    },
    setGroupByFields: (groupByFields: string[]) => {
      void navigate({
        search: (previous) => ({
          ...previous,
          filetree_group_by:
            groupByFields.length === 0
              ? undefined
              : formatGroupByFields(groupByFields),
        }),
      });
      setExpansion(null);
      clearInspectedGroup();
    },
    setViewMode: (nextViewMode: FileTreeViewMode) => {
      void navigate({
        search: (previous) => ({
          ...previous,
          filetree_grouping: nextViewMode === "tree" ? undefined : nextViewMode,
        }),
      });
      setExpansion(null);
      clearInspectedGroup();
    },
    setFileSearch: (nextSearch: string) => {
      void navigate({
        replace: true,
        search: (previous) => ({
          ...previous,
          filetree_search: nextSearch === "" ? undefined : nextSearch,
        }),
      });
    },
    toggleChecked: (fileId: string) => {
      setCheckedFileIds((currentIds) => toggleIds(currentIds, [fileId]));
    },
    toggleFiles: (files: DataFileNode[]) => {
      const shouldClear = files.every((file) => checkedFileIds.has(file.id));
      setCheckedFileIds((currentIds) => {
        const nextIds = new Set(currentIds);
        for (const file of files) {
          if (shouldClear) nextIds.delete(file.id);
          else nextIds.add(file.id);
        }
        return nextIds;
      });
    },
    selectFiles: (files: DataFileNode[]) => {
      setCheckedFileIds(new Set(files.map(({ id }) => id)));
    },
    viewMode,
  };
};
