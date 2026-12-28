import { formatLocaleDateTime, parseUtcDate } from "../../utils/dateUtils";

export const localizeTimestamp = <Value>(value: Value): Value | string => {
  if (typeof value !== "string") return value;
  const date = parseUtcDate(value);
  return date === null ? value : formatLocaleDateTime(date);
};

export const localizeTimestampFields = <
  Details extends Record<string, unknown>,
>(
  details: Details,
): Details => {
  const localized = { ...details };
  for (const [key, value] of Object.entries(details)) {
    if (key.includes("timestamp")) {
      Object.assign(localized, { [key]: localizeTimestamp(value) });
    }
  }
  return localized;
};
