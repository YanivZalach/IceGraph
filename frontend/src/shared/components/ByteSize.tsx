import { useEffect, useId, useRef, useState, type CSSProperties } from "react";
import { createPortal } from "react-dom";
import { copyText } from "../lib/clipboard";
import {
  formatBytes,
  formatExactBytes,
  isValidByteCount,
  type ByteCount,
} from "../lib/formatBytes";

interface ByteSizeProps {
  byteCount: ByteCount;
}

type CopyStatus = "idle" | "copied" | "failed";

/** Hover and keyboard focus can sit on different sizes, but only one tooltip may show. */
const openTooltip: { close: (() => void) | null } = { close: null };

const TOOLTIP_GAP = 6;
const COPY_FEEDBACK_MS = 2000;

const tooltipStyle = (bounds: DOMRect): CSSProperties => ({
  ...(bounds.left > window.innerWidth / 2
    ? { right: window.innerWidth - bounds.right }
    : { left: bounds.left }),
  ...(bounds.top > window.innerHeight / 2
    ? { bottom: window.innerHeight - bounds.top + TOOLTIP_GAP }
    : { top: bounds.bottom + TOOLTIP_GAP }),
});

const ByteSize = ({ byteCount }: ByteSizeProps) => {
  const tooltipId = useId();
  const resetTimer = useRef<ReturnType<typeof setTimeout> | undefined>(
    undefined,
  );
  const buttonRef = useRef<HTMLButtonElement>(null);
  const [position, setPosition] = useState<CSSProperties | null>(null);
  const [copyStatus, setCopyStatus] = useState<CopyStatus>("idle");
  const isOpen = position !== null;

  useEffect(() => {
    if (!isOpen) return;
    const close = (): void => {
      setPosition(null);
    };
    openTooltip.close?.();
    openTooltip.close = close;
    // Tabbing to a size can scroll it into view, so a focused size keeps its tooltip.
    const followFocusOrClose = (): void => {
      const button = buttonRef.current;
      if (button?.matches(":focus-visible")) {
        setPosition(tooltipStyle(button.getBoundingClientRect()));
      } else {
        close();
      }
    };
    const closeOnEscape = (event: KeyboardEvent): void => {
      if (event.key !== "Escape") return;
      event.stopPropagation();
      close();
    };
    window.addEventListener("keydown", closeOnEscape, true);
    window.addEventListener("scroll", followFocusOrClose, true);
    window.addEventListener("resize", close);
    return () => {
      if (openTooltip.close === close) openTooltip.close = null;
      window.removeEventListener("keydown", closeOnEscape, true);
      window.removeEventListener("scroll", followFocusOrClose, true);
      window.removeEventListener("resize", close);
    };
  }, [isOpen]);

  useEffect(
    () => () => {
      clearTimeout(resetTimer.current);
    },
    [],
  );

  if (!isValidByteCount(byteCount)) return <>{String(byteCount)}</>;

  const formattedSize = formatBytes(byteCount);
  const exactBytes = formatExactBytes(byteCount);
  const copiedText = `${formattedSize}, ${exactBytes}`;

  const show = (button: HTMLButtonElement): void => {
    setPosition(tooltipStyle(button.getBoundingClientRect()));
  };
  const hide = (): void => {
    setPosition(null);
  };
  const handleCopy = async (button: HTMLButtonElement): Promise<void> => {
    show(button);
    const isCopied = await copyText(copiedText);
    setCopyStatus(isCopied ? "copied" : "failed");
    clearTimeout(resetTimer.current);
    resetTimer.current = setTimeout(() => {
      setCopyStatus("idle");
    }, COPY_FEEDBACK_MS);
  };

  return (
    <>
      <button
        ref={buttonRef}
        type="button"
        aria-label={`${formattedSize}, copy size`}
        aria-describedby={isOpen ? tooltipId : undefined}
        className="cursor-pointer rounded-sm decoration-dotted underline-offset-4 hover:underline focus-visible:outline-2 focus-visible:outline-accent"
        onMouseEnter={(event) => {
          show(event.currentTarget);
        }}
        onMouseLeave={hide}
        onFocus={(event) => {
          show(event.currentTarget);
        }}
        onBlur={hide}
        onClick={(event) => void handleCopy(event.currentTarget)}
      >
        {formattedSize}
      </button>
      {isOpen &&
        createPortal(
          <span
            id={tooltipId}
            role="tooltip"
            aria-live="polite"
            style={position}
            className="pointer-events-none fixed z-[10000] rounded-lg border border-edge bg-surface-deep px-3 py-2 font-mono text-xs text-ink shadow-xl"
          >
            {copyStatus === "copied"
              ? `Copied: ${copiedText}`
              : copyStatus === "failed"
                ? "Copy failed"
                : `${exactBytes} bytes`}
          </span>,
          document.body,
        )}
    </>
  );
};

export default ByteSize;
