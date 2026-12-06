import { useEffect, useRef } from 'preact/hooks';

interface ConfirmDialogProps {
  title: string;
  body: string;
  confirmLabel: string;
  cancelLabel: string;
  destructive?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}

export function ConfirmDialog({
  title,
  body,
  confirmLabel,
  cancelLabel,
  destructive = true,
  onConfirm,
  onCancel,
}: ConfirmDialogProps) {
  const onCancelRef = useRef(onCancel);
  onCancelRef.current = onCancel;

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCancelRef.current();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, []);

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4 backdrop-blur-sm"
      onClick={(e) => {
        if (e.target === e.currentTarget) onCancel();
      }}
    >
      <div className="m3-dialog-enter w-full max-w-sm rounded-[28px] bg-[var(--md-surface-high)] p-6 shadow-2xl space-y-4">
        <h3 className="text-lg font-semibold text-[var(--md-on-surface)]">{title}</h3>
        <p className="text-sm text-[var(--md-on-surface-variant)] leading-relaxed">{body}</p>
        <div className="flex justify-end gap-2 pt-2">
          <button
            type="button"
            onClick={onCancel}
            className="px-4 py-2 rounded-full text-sm font-medium text-[var(--md-primary)] hover:bg-[var(--md-surface-highest)] transition cursor-pointer"
          >
            {cancelLabel}
          </button>
          <button
            type="button"
            onClick={onConfirm}
            className={`px-5 py-2 rounded-full text-sm font-semibold transition cursor-pointer ${
              destructive
                ? 'bg-[var(--md-error-container)] text-[var(--md-on-error-container)] hover:opacity-90'
                : 'bg-[var(--md-primary)] text-[var(--md-on-primary)] hover:opacity-90'
            }`}
          >
            {confirmLabel}
          </button>
        </div>
      </div>
    </div>
  );
}
