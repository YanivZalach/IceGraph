import type { MouseEvent } from "react";
import PanelIssueNotice from "../../../components/PanelIssueNotice";
import {
  PanelDetailRow,
  PanelSectionTitle,
} from "../../../components/PanelContent";
import { fileTypeLabel } from "../../../graphConstants.js";
import {
  isByteFieldName,
  stripByteUnitFromFieldName,
} from "../../../shared/lib/formatBytes";
import { isEmptyValue } from "../../../shared/lib/isEmptyValue";
import { localizeTimestampFields } from "../../../shared/lib/localizeTimestamps";
import { withLeadingKeys } from "../../../shared/lib/withLeadingKeys";
import { parseSignedInteger } from "../../../shared/components/statisticsTableBase";
import { calculateFileStatistics } from "../model/partitionModel";
import PartitionValues from "../../table/components/PartitionValues";
import type { InspectedFileTreeItem } from "../types";
import FileTreeStatistics from "./FileTreeStatistics";
import FileTreeMetrics from "./FileTreeMetrics";

interface FileTreeInspectorContentProps {
  inspectedItem: InspectedFileTreeItem;
  onViewInGraph: (event: MouseEvent<HTMLButtonElement>, fileId: string) => void;
}

const FILE_SUMMARY_KEYS = new Set([
  "errors",
  "file_path",
  "file_size_in_bytes",
  "format",
  "node_id",
  "partition",
  "partition_match",
  "readable_metrics",
  "row_count",
  "type",
  "virtual_read",
  "warnings",
]);

const LEADING_DETAIL_KEYS = [
  "earliest_appearing_snapshot_id",
  "earliest_appearing_snapshot_timestamp",
  "content_size_in_bytes",
];

const humanizeKey = (key: string): string =>
  key
    .replaceAll("_", " ")
    .replaceAll("-", " ")
    .replace(/^./, (firstCharacter) => firstCharacter.toUpperCase());

const FileTreeInspectorContent = ({
  inspectedItem,
  onViewInGraph,
}: FileTreeInspectorContentProps) => {
  const file = inspectedItem.kind === "file" ? inspectedItem.file : null;
  const inspectedFiles =
    inspectedItem.kind === "partition-path"
      ? inspectedItem.partitionPathNode.allFiles
      : inspectedItem.kind === "partition"
        ? inspectedItem.partition.files
        : null;
  const statistics =
    inspectedFiles === null ? null : calculateFileStatistics(inspectedFiles);
  const fileRecordCount = parseSignedInteger(file?.details.row_count);
  const fileSummaryRows =
    file === null
      ? []
      : [
          [
            {
              data: "Data rows (before deletes)",
              position_delete: "Position-delete file records",
              deletion_vector: "Deleted positions (vector)",
              equality_delete: "Equality delete records",
            }[file.type],
            fileRecordCount !== undefined && fileRecordCount >= 0n
              ? fileRecordCount.toLocaleString()
              : "Unavailable",
          ],
          typeof file.details.format === "string"
            ? ["Format", file.details.format]
            : null,
          ["File type", fileTypeLabel(file.type)],
        ].filter((row): row is [string, string] => row !== null);
  const fileSizeRows =
    file === null
      ? []
      : [
          {
            label:
              file.type === "deletion_vector"
                ? "Puffin file size"
                : "File size",
            byteCount: file.details.file_size_in_bytes,
          },
          {
            label: "Vector size (used in totals)",
            byteCount:
              file.type === "deletion_vector"
                ? file.details.content_size_in_bytes
                : undefined,
          },
        ].filter(({ byteCount }) => byteCount != null);
  const fileDetailRows =
    file === null
      ? []
      : Object.entries(
          withLeadingKeys(
            localizeTimestampFields(file.details),
            LEADING_DETAIL_KEYS,
          ),
        ).filter(
          ([key, value]) => !FILE_SUMMARY_KEYS.has(key) && !isEmptyValue(value),
        );

  return (
    <>
      <PanelIssueNotice type="warning">{file?.warnings}</PanelIssueNotice>
      {file !== null ? (
        <section>
          <PanelSectionTitle className="mb-3">File summary</PanelSectionTitle>
          <div className="flex flex-col gap-3">
            {fileSizeRows.map(({ label, byteCount }) => (
              <PanelDetailRow
                key={label}
                label={label}
                value={byteCount}
                isByteSize
              />
            ))}
            {fileSummaryRows.map(([label, value]) => (
              <PanelDetailRow key={label} label={label} value={value} />
            ))}
          </div>
        </section>
      ) : statistics !== null ? (
        <FileTreeStatistics statistics={statistics} />
      ) : null}
      <FileTreeMetrics
        files={file === null ? (inspectedFiles ?? []) : [file]}
        isAggregated={file === null}
      />
      {file !== null && (
        <>
          <div className="flex justify-center border-y border-edge py-4">
            <button
              type="button"
              onClick={(event) => {
                onViewInGraph(event, file.id);
              }}
              className="w-full cursor-pointer rounded-lg border border-accent px-3 py-2 text-xs font-bold uppercase tracking-wide text-accent hover:bg-accent-muted"
            >
              View in graph
            </button>
          </div>
          <section>
            <PanelSectionTitle className="mb-3">
              File information
            </PanelSectionTitle>
            <div className="flex flex-col gap-3">
              <PanelDetailRow
                label="File path"
                value={file.details.file_path}
              />
              {file.details.partition !== undefined && (
                <PartitionValues kind="file" value={file.details.partition} />
              )}
              {fileDetailRows.map(([key, value]) => (
                <PanelDetailRow
                  key={key}
                  label={humanizeKey(stripByteUnitFromFieldName(key))}
                  value={value}
                  isByteSize={isByteFieldName(key)}
                />
              ))}
            </div>
          </section>
        </>
      )}
    </>
  );
};

export default FileTreeInspectorContent;
