import { Fragment } from "react";
import ByteSize from "../shared/components/ByteSize";
import { isByteFieldName } from "../shared/lib/formatBytes";

const WHOLE_NUMBER_LINE_PATTERN = /^(\s*"(.+)": )"?(\d+)"?(,?)$/;

interface JsonValueProps {
  json: string;
}

const JsonValue = ({ json }: JsonValueProps) =>
  json.split("\n").map((line, index) => {
    const [, prefix, fieldName = "", byteCount = "", suffix] =
      WHOLE_NUMBER_LINE_PATTERN.exec(line) ?? [];
    return (
      <Fragment key={index}>
        {index > 0 && "\n"}
        {isByteFieldName(fieldName) ? (
          <>
            {prefix}
            <ByteSize byteCount={byteCount} />
            {suffix}
          </>
        ) : (
          line
        )}
      </Fragment>
    );
  });

export default JsonValue;
