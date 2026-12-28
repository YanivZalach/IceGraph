import ByteSize from "../../../../shared/components/ByteSize";
import { isByteFieldName } from "../../../../shared/lib/formatBytes";
import { humanizeValue } from "../../lib/format/humanizeSummary";

interface SummaryValueProps {
  label: string;
  value: string;
}

const SummaryValue = ({ label, value }: SummaryValueProps) =>
  isByteFieldName(label) ? (
    <ByteSize byteCount={value} />
  ) : (
    humanizeValue(value, false)
  );

export default SummaryValue;
