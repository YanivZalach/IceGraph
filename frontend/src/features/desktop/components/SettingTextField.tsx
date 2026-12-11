import { CONTROL_CLASS, LABEL_CLASS } from "../controlClass";

interface SettingTextFieldProps {
  label: string;
  value: string;
  placeholder: string;
  isSecret?: boolean;
  onChange: (value: string) => void;
}

const SettingTextField = ({
  label,
  value,
  placeholder,
  isSecret = false,
  onChange,
}: SettingTextFieldProps) => (
  <label className="flex flex-col gap-1.5">
    <span className={LABEL_CLASS}>{label}</span>
    <input
      type={isSecret ? "password" : "text"}
      value={value}
      placeholder={placeholder}
      autoComplete="off"
      spellCheck={false}
      className={CONTROL_CLASS}
      onChange={(event) => {
        onChange(event.target.value);
      }}
    />
  </label>
);
export default SettingTextField;
