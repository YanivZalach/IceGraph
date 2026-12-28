import { PANEL_FIELD_LABEL_CLASS } from "../../../../components/PanelContent";
import { cn } from "../../../../shared/lib/cn";
import { UI_FIELD_LABEL_CLASS } from "../../../../uiTypography";
import Chip from "../Chip";
import type {
  ChangeCountCell,
  ChangeCountRow,
  ChangeValueRow,
} from "../../lib/details/summaryTables";
import { humanizeLabel } from "../../lib/format/humanizeSummary";
import SummaryValue from "./SummaryValue";

interface ChangeCountsSectionProps {
  title: string;
  counts: ChangeCountRow[];
  rows: ChangeValueRow[];
}

interface CountValueProps {
  metric: string;
  cell: ChangeCountCell | null;
}

const CountValue = ({ metric, cell }: CountValueProps) => {
  if (cell === null) {
    return <>—</>;
  }
  const signedValue = (
    <>
      {cell.sign}
      <SummaryValue label={metric} value={cell.value} />
    </>
  );
  return cell.emphasis === null ? (
    signedValue
  ) : (
    <Chip text={signedValue} tone={cell.emphasis} />
  );
};

const CELL_CLASS = cn(
  "py-2 pl-3 text-right font-mono text-xs whitespace-nowrap",
  "text-slate-400",
);
const LABEL_CELL_CLASS = cn(
  UI_FIELD_LABEL_CLASS,
  "py-2 normal-case break-words",
);
const HEADER_CELL_CLASS = cn(UI_FIELD_LABEL_CLASS, "pl-3 text-right");

const ChangeCountsSection = ({
  title,
  counts,
  rows,
}: ChangeCountsSectionProps) => (
  <section>
    <h3 className={`mb-1 ${PANEL_FIELD_LABEL_CLASS}`}>{title}</h3>
    <table className="w-full table-fixed">
      <colgroup>
        <col className="w-1/2" />
        <col />
        <col />
      </colgroup>
      {counts.length > 0 && (
        <thead>
          <tr>
            <td />
            <th className={HEADER_CELL_CLASS}>added</th>
            <th className={HEADER_CELL_CLASS}>removed</th>
          </tr>
        </thead>
      )}
      <tbody>
        {counts.map((count) => (
          <tr key={count.metric} className="border-b border-edge last:border-0">
            <td className={LABEL_CELL_CLASS}>{humanizeLabel(count.metric)}</td>
            <td className={CELL_CLASS}>
              <CountValue metric={count.metric} cell={count.added} />
            </td>
            <td className={CELL_CLASS}>
              <CountValue metric={count.metric} cell={count.removed} />
            </td>
          </tr>
        ))}
        {rows.map((row) => (
          <tr key={row.label} className="border-b border-edge last:border-0">
            <td className={LABEL_CELL_CLASS}>{humanizeLabel(row.label)}</td>
            <td
              colSpan={2}
              className={cn(
                "py-2 pl-3 text-right font-mono text-xs break-words",
                row.isEmphasized
                  ? "font-semibold text-slate-100"
                  : "text-slate-400",
              )}
            >
              {row.value === null ? (
                "—"
              ) : (
                <SummaryValue label={row.label} value={row.value} />
              )}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  </section>
);

export default ChangeCountsSection;
