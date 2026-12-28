export const withLeadingKeys = <Fields extends Record<string, unknown>>(
  fields: Fields,
  leadingKeys: readonly string[],
): Fields => {
  const leading: Record<string, unknown> = {};
  for (const key of leadingKeys) {
    if (key in fields) leading[key] = fields[key];
  }
  return Object.assign(leading, fields);
};
