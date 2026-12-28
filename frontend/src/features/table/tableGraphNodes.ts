import { z } from "zod";
import { FileType } from "../../graphConstants";
import type { GraphNode } from "./api/graphSchemas";
import { icebergIntegerSchema } from "./api/metadataSchemas";

const fileIdSchema = z.union([z.string(), z.number()]).transform(String);
const snapshotIdSchema = icebergIntegerSchema.transform(String);

const referencesSchema = z
  .custom<Record<string, unknown>>(
    (refs) => typeof refs === "object" && refs !== null && !Array.isArray(refs),
    "Invalid input: expected an object",
  )
  // Entries, because an object would lose a reference named "__proto__".
  .transform((refs) =>
    Object.entries(refs).map(([name, reference]) => ({ name, reference })),
  )
  .pipe(
    z.array(
      z.object({
        name: z.string(),
        reference: z.object({
          type: z.string(),
          "snapshot-id": snapshotIdSchema,
        }),
      }),
    ),
  );

const linkFieldsSchema = z.object({
  snapshot_id: snapshotIdSchema.nullish(),
  parent_id: snapshotIdSchema.nullish(),
  earliest_appearing_snapshot_id: snapshotIdSchema.nullish(),
  referenced_data_file: z.string().nullish(),
  child_files: z.array(fileIdSchema).nullish(),
  deleted_child_files: z.array(fileIdSchema).nullish(),
  errors: z.array(z.string()).nullish(),
  warnings: z.array(z.string()).nullish(),
  refs: referencesSchema.nullish(),
});

interface SnapshotReference {
  name: string;
  type: string;
  snapshotId: string;
}

export interface TableGraphNode {
  id: string;
  label: string;
  type: string;
  snapshotId: string | null;
  parentSnapshotId: string | null;
  addedSnapshotId: string | null;
  referencedDataFileId: string | null;
  childIds: string[];
  deletedChildIds: string[];
  errors: string[];
  warnings: string[];
  refs: SnapshotReference[];
  details: GraphNode;
}

type TableGraphNodes =
  | { success: true; nodes: TableGraphNode[] }
  | { success: false; issues: string[] };

export const isMetadataNode = (node: TableGraphNode): boolean =>
  node.type === FileType.MAIN_METADATA || node.type === FileType.METADATA;

export const readTableGraphNodes = (nodes: GraphNode[]): TableGraphNodes => {
  const tableNodes: TableGraphNode[] = [];
  const issues: string[] = [];
  for (const [index, details] of nodes.entries()) {
    const links = linkFieldsSchema.safeParse(details);
    if (!links.success) {
      for (const { message, path } of links.error.issues) {
        issues.push(`nodes.${String(index)}.${path.join(".")}: ${message}`);
      }
      continue;
    }
    tableNodes.push({
      id: details.node_id,
      label: details.node_id.split("/").pop() ?? details.node_id,
      type: details.type,
      snapshotId: links.data.snapshot_id ?? null,
      parentSnapshotId: links.data.parent_id ?? null,
      addedSnapshotId: links.data.earliest_appearing_snapshot_id ?? null,
      referencedDataFileId: links.data.referenced_data_file ?? null,
      childIds: links.data.child_files ?? [],
      deletedChildIds: links.data.deleted_child_files ?? [],
      errors: links.data.errors ?? [],
      warnings: links.data.warnings ?? [],
      refs: (links.data.refs ?? []).map(({ name, reference }) => ({
        name,
        type: reference.type,
        snapshotId: reference["snapshot-id"],
      })),
      details,
    });
  }
  return issues.length === 0
    ? { success: true, nodes: tableNodes }
    : { success: false, issues };
};
