import { useState } from "react";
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

export const usePartitionFilesState = () => {
  const navigate = useNavigate({ from: "/partition/filetree" });
  const search = useSearch({ from: "/partition/filetree" });
  const requestedGroupByFields =
    parseGroupByFields(search.filetree_group_by) ?? [];
  const viewMode = search.filetree_grouping ?? "tree";
  const fileSearch = search.filetree_search ?? "";
  const [expandedItemIds, setExpandedItemIds] = useState<Set<string> | null>(
    null,
  );
  const [checkedFileIds, setCheckedFileIds] = useState(new Set<string>());
  const [inspectedItem, setInspectedItem] =
    useState<InspectedFileTreeItem | null>(null);

  const clearInspectedGroup = () => {
    setInspectedItem((current) => (current?.kind === "file" ? current : null));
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
    setExpandedItemIds,
    setInspectedItem,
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
      setExpandedItemIds(null);
      clearInspectedGroup();
    },
    setViewMode: (nextViewMode: FileTreeViewMode) => {
      void navigate({
        search: (previous) => ({
          ...previous,
          filetree_grouping: nextViewMode === "tree" ? undefined : nextViewMode,
        }),
      });
      setExpandedItemIds(null);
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
