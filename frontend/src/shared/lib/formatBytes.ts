const BYTES_PER_UNIT_STEP = 1024;
const SIZE_UNITS = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"] as const;

const BYTE_FIELD_SUFFIX_PATTERN = /(^|[-_])(in[-_])?bytes$/;
const WHOLE_NUMBER_PATTERN = /^-?\d+$/;

export type ByteCount = string | number | bigint;

export const isByteFieldName = (fieldName: string): boolean =>
  BYTE_FIELD_SUFFIX_PATTERN.test(fieldName);

export const stripByteUnitFromFieldName = (fieldName: string): string =>
  fieldName.replace(BYTE_FIELD_SUFFIX_PATTERN, "") || fieldName;

export const isValidByteCount = (byteCount: ByteCount): boolean =>
  String(byteCount).trim() !== "" && Number.isFinite(Number(byteCount));

const roundToTwoDecimals = (value: number): number =>
  Math.round(value * 100) / 100;

export const formatBytes = (byteCount: ByteCount): string => {
  if (!isValidByteCount(byteCount)) return String(byteCount);

  let valueInUnit = Number(byteCount);
  let unit: string = SIZE_UNITS[0];
  for (const largerUnit of SIZE_UNITS.slice(1)) {
    // Compares the rounded value, so 1023.999 KiB reads 1 MiB rather than 1024 KiB.
    if (Math.abs(roundToTwoDecimals(valueInUnit)) < BYTES_PER_UNIT_STEP) break;
    valueInUnit /= BYTES_PER_UNIT_STEP;
    unit = largerUnit;
  }

  return `${String(roundToTwoDecimals(valueInUnit))} ${unit}`;
};

/** Whole counts keep every digit. Only averages have a fraction, which is rounded. */
export const formatExactBytes = (byteCount: ByteCount): string => {
  const byteCountText = String(byteCount);
  return WHOLE_NUMBER_PATTERN.test(byteCountText) ||
    !isValidByteCount(byteCount)
    ? byteCountText
    : String(roundToTwoDecimals(Number(byteCount)));
};
