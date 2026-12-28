import { useState } from "react";
import type { ReactNode } from "react";
import CopyIconButton from "./CopyIconButton";
import JsonValue from "./JsonValue";
import PanelSubtitle from "./PanelSubtitle";
import ByteSize from "../shared/components/ByteSize";
import {
  isByteFieldName,
  stripByteUnitFromFieldName,
} from "../shared/lib/formatBytes";
import {
  UI_BODY_MUTED_ITALIC_CLASS,
  UI_FIELD_LABEL_CLASS,
  UI_FIELD_LABEL_WIDE_CLASS,
  UI_SECTION_HEADING_CLASS,
} from "../uiTypography";

export const PANEL_TITLE_CLASS =
  "text-base font-bold uppercase tracking-wide text-ink leading-snug";

export { PANEL_SUBTITLE_CLASS } from "./PanelSubtitle";

export const PANEL_META_CLASS = "text-sm text-ink mt-1";

export const PANEL_FIELD_LABEL_CLASS = UI_FIELD_LABEL_CLASS;

export const PANEL_FIELD_LABEL_WIDE_CLASS = UI_FIELD_LABEL_WIDE_CLASS;

export const PANEL_SECTION_TITLE_CLASS = UI_SECTION_HEADING_CLASS;

export const PANEL_VALUE_CLASS =
  "block font-mono bg-canvas text-slate-200 pl-3 pr-9 py-2 rounded-lg text-xs whitespace-pre overflow-x-auto break-normal";

export const PANEL_COLLAPSE_TOGGLE_CLASS =
  "text-xs font-bold uppercase tracking-wide text-accent hover:text-white transition shrink-0";

export const PANEL_STATUS_BADGE_CLASS =
  "inline-flex items-center gap-1.5 bg-accent/10 text-accent px-2.5 py-1 rounded-md text-xs font-bold uppercase tracking-wide w-fit";

export const PANEL_EMPTY_MESSAGE_CLASS = UI_BODY_MUTED_ITALIC_CLASS;

export const DEFAULT_COLLAPSE_LINES = 15;

interface PanelHeaderProps {
  meta?: ReactNode;
  preserveSubtitleEnd?: boolean;
  subtitle?: string | null;
  title: ReactNode;
  titleColor?: string | null;
}

export const PanelHeader = ({
  title,
  titleColor = null,
  subtitle = null,
  meta = null,
  preserveSubtitleEnd = false,
}: PanelHeaderProps) => {
  return (
    <div className="min-w-0 pr-4">
      <div
        className={PANEL_TITLE_CLASS}
        style={titleColor ? { color: titleColor } : undefined}
      >
        {title}
      </div>
      {subtitle ? (
        <PanelSubtitle preserveEnd={preserveSubtitleEnd} subtitle={subtitle} />
      ) : null}
      {meta ? <div className={PANEL_META_CLASS}>{meta}</div> : null}
    </div>
  );
};

interface PanelSectionTitleProps {
  children: ReactNode;
  className?: string;
}

export const PanelSectionTitle = ({
  children,
  className = "",
}: PanelSectionTitleProps) => {
  return (
    <div className={`${PANEL_SECTION_TITLE_CLASS} ${className}`}>
      {children}
    </div>
  );
};

interface PanelDetailRowProps {
  collapseLineCount?: number;
  isByteSize?: boolean;
  label: ReactNode;
  relaxedCollapse?: boolean;
  value: unknown;
}

export const PanelDetailRow = ({
  label,
  value,
  relaxedCollapse = false,
  collapseLineCount = DEFAULT_COLLAPSE_LINES,
  isByteSize = typeof label === "string" && isByteFieldName(label),
}: PanelDetailRowProps) => {
  const displayLabel =
    typeof label === "string" ? stripByteUnitFromFieldName(label) : label;
  const byteCount =
    isByteSize && (typeof value === "string" || typeof value === "number")
      ? value
      : null;
  const textToCopy = (() => {
    if (value === null || value === undefined || value === "") return "";
    if (typeof value === "object") return JSON.stringify(value, null, 2);
    if (
      typeof value === "string" ||
      typeof value === "number" ||
      typeof value === "bigint" ||
      typeof value === "boolean"
    ) {
      return String(value);
    }
    return "";
  })();
  const hasValue = textToCopy !== "";
  const lineCount = hasValue ? textToCopy.split("\n").length : 0;
  const isCollapsible = lineCount > collapseLineCount;
  const [isCollapsed, setIsCollapsed] = useState(true);

  return (
    <div>
      <div className="flex items-center justify-between mb-1 gap-2">
        <span className={`block ${PANEL_FIELD_LABEL_CLASS}`}>
          {displayLabel}
        </span>
        {isCollapsible && (
          <button
            type="button"
            onClick={() => {
              setIsCollapsed((previous) => !previous);
            }}
            className={PANEL_COLLAPSE_TOGGLE_CLASS}
          >
            {isCollapsed ? `(${String(lineCount)} lines) ▼` : "▲"}
          </button>
        )}
      </div>
      <div className="relative">
        {hasValue && byteCount === null && (
          <CopyIconButton
            text={textToCopy}
            className="absolute top-1 right-2 z-10"
          />
        )}
        <span
          className={PANEL_VALUE_CLASS}
          onFocus={(event) => {
            // Tabbing can reach a size hidden below the collapsed edge.
            if (event.target.matches(":focus-visible")) setIsCollapsed(false);
          }}
          style={
            isCollapsible && isCollapsed
              ? {
                  maxHeight: relaxedCollapse ? "22lh" : "10lh",
                  overflow: "hidden",
                  maskImage:
                    "linear-gradient(to bottom, black 60%, transparent 100%)",
                  WebkitMaskImage:
                    "linear-gradient(to bottom, black 60%, transparent 100%)",
                }
              : {}
          }
        >
          {!hasValue ? (
            "-"
          ) : byteCount !== null ? (
            <ByteSize byteCount={byteCount} />
          ) : typeof value === "object" ? (
            <JsonValue json={textToCopy} />
          ) : (
            textToCopy
          )}
        </span>
      </div>
    </div>
  );
};
