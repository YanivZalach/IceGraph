import type { SnapshotSummary } from "../../api/nodeSchemas";
import type { SummaryEntry } from "./groupSnapshotSummary";

export type ChangeSide = "added" | "removed";

export interface ChangeCountCell {
  value: string;
  sign: string;
  emphasis: ChangeSide | null;
}

export interface ChangeCountRow {
  metric: string;
  added: ChangeCountCell | null;
  removed: ChangeCountCell | null;
}

export interface ChangeValueRow {
  label: string;
  value: string | null;
  isEmphasized: boolean;
}

export interface ChangeCounts {
  counts: ChangeCountRow[];
  rest: ChangeValueRow[];
}

const SIGN_BY_SIDE: Record<ChangeSide, string> = { added: "+", removed: "−" };

const ALL_ZEROS_PATTERN = /^0+$/;

const isZeroValue = (value: string): boolean => ALL_ZEROS_PATTERN.test(value);

const sideOfKey = (key: string): ChangeSide | null => {
  if (key.startsWith("added-")) {
    return "added";
  }
  if (key.startsWith("deleted-") || key.startsWith("removed-")) {
    return "removed";
  }
  return null;
};

const countCell = (
  value: string | null,
  side: ChangeSide,
): ChangeCountCell | null => {
  if (value === null) {
    return null;
  }
  return isZeroValue(value)
    ? { value, sign: "", emphasis: null }
    : { value, sign: SIGN_BY_SIDE[side], emphasis: side };
};

const changeValueRow = ([label, value]: SummaryEntry): ChangeValueRow => ({
  label,
  value: value === "" ? null : value,
  isEmphasized: value !== "" && !isZeroValue(value),
});

// Iceberg spells the negative side either `deleted-` or `removed-`.
export const buildChangeCounts = (entries: SummaryEntry[]): ChangeCounts => {
  const sidesByMetric = new Map<
    string,
    { added: string | null; removed: string | null }
  >();
  const rest: SummaryEntry[] = [];

  for (const [key, value] of entries) {
    const side = sideOfKey(key);
    const metric = key.slice(key.indexOf("-") + 1);
    if (side === null || metric === "") {
      rest.push([key, value]);
      continue;
    }

    const sides = sidesByMetric.get(metric) ?? { added: null, removed: null };
    if (sides[side] !== null) {
      rest.push([key, value]);
      continue;
    }
    sides[side] = value;
    sidesByMetric.set(metric, sides);
  }

  return {
    counts: [...sidesByMetric].map(([metric, sides]) => ({
      metric,
      added: countCell(sides.added, "added"),
      removed: countCell(sides.removed, "removed"),
    })),
    rest: rest.map(changeValueRow),
  };
};

export interface BeforeAfterRow {
  metric: string;
  before: string | null;
  after: string;
}

export const buildBeforeAfterRows = (
  totalEntries: SummaryEntry[],
  parentSummary: SnapshotSummary | null,
): BeforeAfterRow[] =>
  totalEntries.map(([key, value]) => ({
    metric: key.startsWith("total-") ? key.slice("total-".length) : key,
    before: parentSummary?.[key] ?? null,
    after: value,
  }));
