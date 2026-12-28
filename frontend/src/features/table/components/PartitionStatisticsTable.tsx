import { createColumnHelper } from "@tanstack/react-table";
import type { ReactNode } from "react";
import type { z } from "zod";
import { UI_HELPER_TEXT_CLASS } from "../../../uiTypography";
import {
  isByteFieldName,
  stripByteUnitFromFieldName,
} from "../../../shared/lib/formatBytes";
import ByteSize from "../../../shared/components/ByteSize";
import StatisticsTable from "../../../shared/components/StatisticsTable";
import {
  formatValue,
  parseSignedInteger,
  STATISTICS_TABLE_FEATURES,
} from "../../../shared/components/statisticsTableBase";
import { compareBigInts } from "../../../utils/readableMetricsStatistics";
import { formatLocaleDateTime } from "../../../utils/dateUtils";
import type { partitionStatisticsRowSchema } from "../api/graphSchemas";
import { formatPartitionLabel } from "../partitionLabel";
import PartitionLabel from "./PartitionLabel";

type PartitionStatisticsRow = z.infer<typeof partitionStatisticsRowSchema>;

interface PartitionStatisticsTableProps {
  partitionsCount: number | string | null;
  sampledPartitions: PartitionStatisticsRow[];
}

const PARTITION_COLUMN = "partition";
const LAST_UPDATED_AT_COLUMN = "last_updated_at";

const columnHelper = createColumnHelper<
  typeof STATISTICS_TABLE_FEATURES,
  PartitionStatisticsRow
>();

const getColumnValue = (
  row: PartitionStatisticsRow,
  columnId: string,
): unknown =>
  columnId === PARTITION_COLUMN && row.partition !== undefined
    ? formatPartitionLabel(row.partition)
    : row[columnId];

const comparePartitionValues = (first: unknown, second: unknown): number => {
  const firstNumber = parseSignedInteger(first);
  const secondNumber = parseSignedInteger(second);
  if (firstNumber !== undefined && secondNumber !== undefined) {
    return compareBigInts(firstNumber, secondNumber);
  }
  return formatValue(first).localeCompare(formatValue(second));
};

const formatPartitionValue = (columnId: string, value: unknown): ReactNode => {
  if (columnId === LAST_UPDATED_AT_COLUMN && typeof value === "number") {
    return formatLocaleDateTime(new Date(value));
  }
  if (
    isByteFieldName(columnId) &&
    (typeof value === "number" || typeof value === "string")
  ) {
    return <ByteSize byteCount={value} />;
  }
  return formatValue(value);
};

const buildColumns = (sampledPartitions: PartitionStatisticsRow[]) =>
  [...new Set(sampledPartitions.flatMap((row) => Object.keys(row)))].map(
    (columnId) =>
      columnHelper.accessor((row) => getColumnValue(row, columnId), {
        cell: ({ getValue, row }) =>
          columnId === PARTITION_COLUMN &&
          row.original.partition !== undefined ? (
            <PartitionLabel partition={row.original.partition} />
          ) : (
            formatPartitionValue(columnId, getValue())
          ),
        header: isByteFieldName(columnId)
          ? stripByteUnitFromFieldName(columnId)
          : columnId,
        id: columnId,
        sortFn: (first, second) =>
          comparePartitionValues(
            getColumnValue(first.original, columnId),
            getColumnValue(second.original, columnId),
          ),
        sortUndefined: "last",
      }),
  );

const PartitionStatisticsTable = ({
  partitionsCount,
  sampledPartitions,
}: PartitionStatisticsTableProps) => {
  const isSampledByLastUpdate = sampledPartitions.some(
    (row) => LAST_UPDATED_AT_COLUMN in row,
  );

  return (
    <StatisticsTable
      columns={buildColumns(sampledPartitions)}
      description={
        <p className={`${UI_HELPER_TEXT_CLASS} mb-2`}>
          Showing {sampledPartitions.length} of{" "}
          {partitionsCount ?? sampledPartitions.length} partitions
          {isSampledByLastUpdate ? ", sampled by most recent update" : ""}
        </p>
      }
      getRowId={(_row, index) => String(index)}
      rowHeaderColumnId={PARTITION_COLUMN}
      rows={sampledPartitions}
      title="Partitions"
    />
  );
};

export default PartitionStatisticsTable;
