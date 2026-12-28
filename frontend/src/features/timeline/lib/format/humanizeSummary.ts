import { stripByteUnitFromFieldName } from "../../../../shared/lib/formatBytes";

const thousandsSeparatorFormatter = new Intl.NumberFormat("en-US");

/** 15 digits keeps Number() exact; anything longer is an id, not a count. */
const SMALL_WHOLE_NUMBER_PATTERN = /^\d{1,15}$/;

/** The timeline speaks SQL, not Iceberg: what the spec calls records, users know as rows. */
const LABEL_OVERRIDES: Record<string, string> = { records: "Rows" };

export const humanizeLabel = (label: string): string => {
  const override = LABEL_OVERRIDES[label];
  if (override !== undefined) {
    return override;
  }
  if (label.includes(".")) {
    return label;
  }
  const spaced = stripByteUnitFromFieldName(label).replace(/-/g, " ");
  return spaced.charAt(0).toUpperCase() + spaced.slice(1);
};

export const humanizeValue = (value: string, isCopyable: boolean): string => {
  if (isCopyable) {
    return value;
  }
  if (SMALL_WHOLE_NUMBER_PATTERN.test(value)) {
    return thousandsSeparatorFormatter.format(Number(value));
  }
  return value;
};
