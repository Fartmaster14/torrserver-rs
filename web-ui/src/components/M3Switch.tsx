import { Check } from './Icons';

interface M3SwitchProps {
  checked: boolean;
  onChange: (checked: boolean) => void;
  label: string;
  description?: string;
}

export function M3Switch({ checked, onChange, label, description }: M3SwitchProps) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      onClick={() => onChange(!checked)}
      className="w-full flex items-center justify-between gap-3 py-2 px-3 rounded-xl hover:bg-[var(--md-surface-highest)]/50 transition text-left cursor-pointer"
    >
      <div className="min-w-0">
        <div className="text-sm font-medium text-[var(--md-on-surface)]">{label}</div>
        {description && (
          <div className="text-xs text-[var(--md-on-surface-variant)] mt-0.5">{description}</div>
        )}
      </div>
      <span
        className={`relative inline-flex h-7 w-12 shrink-0 items-center rounded-full transition-colors duration-200 ${
          checked
            ? 'bg-[var(--md-primary)]'
            : 'bg-[var(--md-surface-highest)] ring-1 ring-inset ring-[var(--md-outline-variant)]'
        }`}
      >
        <span
          className={`inline-flex h-5 w-5 items-center justify-center rounded-full shadow-xs transition-transform duration-200 ${
            checked
              ? 'translate-x-6 bg-[var(--md-on-primary)] text-[var(--md-primary)]'
              : 'translate-x-1 bg-[var(--md-on-surface-variant)] text-transparent'
          }`}
        >
          {checked && <Check className="w-3 h-3 stroke-[3]" />}
        </span>
      </span>
    </button>
  );
}
