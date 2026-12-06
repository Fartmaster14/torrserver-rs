import { X } from './Icons';

export interface ToastMessage {
  id: number;
  text: string;
  isError?: boolean;
}

interface SnackbarProps {
  toast: ToastMessage | null;
  onDismiss: () => void;
}

export function Snackbar({ toast, onDismiss }: SnackbarProps) {
  if (!toast) return null;

  return (
    <div className="fixed bottom-5 left-5 z-50 max-w-sm m3-toast-enter">
      <div
        role="status"
        className={`flex items-center gap-3 px-4 py-3 rounded-2xl shadow-xl text-sm font-medium ${
          toast.isError
            ? 'bg-[var(--md-error-container)] text-[var(--md-on-error-container)]'
            : 'bg-[var(--md-toast-bg)] text-[var(--md-toast-fg)]'
        }`}
      >
        <span className="flex-1 break-words">{toast.text}</span>
        <button
          type="button"
          onClick={onDismiss}
          aria-label="Dismiss"
          className="p-1 rounded-full opacity-75 hover:opacity-100 cursor-pointer"
        >
          <X className="w-4 h-4" />
        </button>
      </div>
    </div>
  );
}
