import {
  BRANCH_CONNECTION_COLOR,
  DELETED_DATA_FILE_CONNECTION_COLOR,
  DELETION_VECTOR_CONNECTION_COLOR,
  DELETION_VECTOR_CONNECTION_LABEL,
  FileType,
  MAIN_BRANCH_NAME,
  STATISTICS_CONNECTION_COLORS,
  STATISTICS_CONNECTION_CURVATURE,
} from "../../../graphConstants";
import {
  isMetadataNode,
  type TableGraphNode,
} from "../../table/tableGraphNodes";
import type { GraphLink } from "./graphModel";

const DEFAULT_LINK_COLOR = "#999";
const LINK_CURVATURE = 0.1;
const DELETED_CONNECTION_LABEL = "deleted";

export const linkBetween = (
  source: string,
  target: string,
  style: Partial<GraphLink> = {},
): GraphLink => ({
  source,
  target,
  color: DEFAULT_LINK_COLOR,
  label: "",
  curvature: 0,
  bend: "none",
  labelPosition: 0.25,
  dashed: false,
  ...style,
});

const metadataLinks = (
  node: TableGraphNode,
  snapshotNodeIds: ReadonlyMap<string, string>,
  statisticsColors: ReadonlyMap<string, string>,
): GraphLink[] => {
  const links: GraphLink[] = [];
  const currentSnapshotNodeId =
    node.snapshotId === null ? undefined : snapshotNodeIds.get(node.snapshotId);
  if (currentSnapshotNodeId !== undefined) {
    links.push(linkBetween(node.id, currentSnapshotNodeId));
  }

  const branchNames: Record<string, string[]> = {};
  for (const { name, type, snapshotId } of node.refs) {
    if (type !== "branch" || name === MAIN_BRANCH_NAME) continue;
    (branchNames[snapshotId] ??= []).push(name);
  }
  for (const [snapshotId, names] of Object.entries(branchNames)) {
    const branchNodeId = snapshotNodeIds.get(snapshotId);
    if (branchNodeId === undefined) continue;
    links.push(
      linkBetween(node.id, branchNodeId, {
        color: BRANCH_CONNECTION_COLOR,
        label: names.join(", "),
        curvature: LINK_CURVATURE,
      }),
    );
  }

  for (const childId of node.childIds) {
    const color = statisticsColors.get(childId);
    if (color === undefined) continue;
    links.push(
      linkBetween(node.id, childId, {
        color,
        curvature: STATISTICS_CONNECTION_CURVATURE,
      }),
    );
  }
  return links;
};

const childLinks = (
  node: TableGraphNode,
  nodeIds: ReadonlySet<string>,
): GraphLink[] => {
  const links: GraphLink[] = [];
  const referencedId = node.referencedDataFileId;
  if (
    node.type === FileType.DELETION_VECTOR &&
    referencedId !== null &&
    nodeIds.has(referencedId)
  ) {
    links.push(
      linkBetween(node.id, referencedId, {
        color: DELETION_VECTOR_CONNECTION_COLOR,
        label: DELETION_VECTOR_CONNECTION_LABEL,
        curvature: LINK_CURVATURE,
        bend: "right",
        labelPosition: 0.5,
      }),
    );
  }

  const deletedIds = new Set(
    node.type === FileType.MANIFEST ? node.deletedChildIds : [],
  );
  for (const childId of node.childIds) {
    if (!nodeIds.has(childId)) continue;
    links.push(
      linkBetween(
        node.id,
        childId,
        deletedIds.has(childId)
          ? {
              color: DELETED_DATA_FILE_CONNECTION_COLOR,
              label: DELETED_CONNECTION_LABEL,
              labelPosition: 0.5,
            }
          : {},
      ),
    );
  }
  return links;
};

export const buildFileLinks = (nodes: TableGraphNode[]): GraphLink[] => {
  const nodeIds = new Set(nodes.map((node) => node.id));
  const snapshotNodeIds = new Map<string, string>();
  const statisticsColors = new Map<string, string>();
  for (const node of nodes) {
    if (node.type === FileType.SNAPSHOT && node.snapshotId !== null) {
      snapshotNodeIds.set(node.snapshotId, node.id);
    }
    const color = STATISTICS_CONNECTION_COLORS[node.type];
    if (color !== undefined) statisticsColors.set(node.id, color);
  }
  return nodes.flatMap((node) =>
    isMetadataNode(node)
      ? metadataLinks(node, snapshotNodeIds, statisticsColors)
      : childLinks(node, nodeIds),
  );
};
