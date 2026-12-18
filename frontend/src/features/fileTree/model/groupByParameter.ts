const GROUP_BY_SEPARATOR = ",";

const decodeFieldName = (fieldName: string): string => {
  try {
    return decodeURIComponent(fieldName);
  } catch {
    return fieldName;
  }
};

export const parseGroupByFields = (
  value: string | undefined,
): string[] | null => {
  if (value === undefined) return null;
  if (value === "") return [];
  return value.split(GROUP_BY_SEPARATOR).map(decodeFieldName);
};

export const formatGroupByFields = (fields: string[]): string =>
  fields
    .map((fieldName) => encodeURIComponent(fieldName))
    .join(GROUP_BY_SEPARATOR);
