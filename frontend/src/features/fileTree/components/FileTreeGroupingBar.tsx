import { cn } from "../../../shared/lib/cn";
import type { FileTreeViewMode } from "../types";
import FileTreeGroupBySelector from "./FileTreeGroupBySelector";

interface FileTreeGroupingBarProps {
  fieldNames: string[];
  groupByFields: string[];
  onGroupByChange: (groupByFields: string[]) => void;
  onViewModeChange: (viewMode: FileTreeViewMode) => void;
  viewMode: FileTreeViewMode;
}

const FileTreeGroupingBar = ({
  fieldNames,
  groupByFields,
  onGroupByChange,
  onViewModeChange,
  viewMode,
}: FileTreeGroupingBarProps) => (
  <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-edge bg-surface px-3 py-2 shadow-md">
    <FileTreeGroupBySelector
      fieldNames={fieldNames}
      groupByFields={groupByFields}
      onChange={onGroupByChange}
    />
    <div
      role="group"
      aria-label="File tree layout"
      className="grid shrink-0 grid-cols-2 overflow-hidden rounded-lg border border-edge"
    >
      {(["flat", "tree"] as const).map((mode) => (
        <button
          key={mode}
          type="button"
          aria-pressed={viewMode === mode}
          onClick={() => {
            onViewModeChange(mode);
          }}
          className={cn(
            "cursor-pointer px-3 py-1 text-xs capitalize first:border-r first:border-edge",
            viewMode === mode
              ? "bg-accent text-white"
              : "bg-canvas text-slate-400 hover:text-ink",
          )}
        >
          {mode}
        </button>
      ))}
    </div>
  </div>
);

export default FileTreeGroupingBar;
