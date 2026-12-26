import { createContext, useCallback, useContext, useMemo, useRef, useState } from 'react'
import { AlertCircle, AlertTriangle, CheckCircle2, Info, X } from 'lucide-react'

const ToastContext = createContext({
  toast: () => {},
  success: () => {},
  error: () => {},
  info: () => {},
  warning: () => {},
  dismiss: () => {},
})

const ICONS = {
  success: { Icon: CheckCircle2, color: 'var(--status-ok)' },
  error: { Icon: AlertCircle, color: 'var(--status-danger)' },
  warning: { Icon: AlertTriangle, color: 'var(--status-warn)' },
  info: { Icon: Info, color: 'var(--status-info)' },
}

export function ToastProvider({ children }) {
  const [items, setItems] = useState([])
  const idRef = useRef(0)

  const dismiss = useCallback((id) => {
    setItems((prev) => prev.filter((item) => item.id !== id))
  }, [])

  const toast = useCallback(
    ({ type = 'info', title, description = '', durationMs, action = null }) => {
      const id = `toast-${++idRef.current}`
      const timeout = durationMs ?? (type === 'error' ? 6500 : action ? 6000 : 4200)
      setItems((prev) => [...prev.slice(-4), { id, type, title, description, action }])
      if (timeout > 0) {
        window.setTimeout(() => {
          setItems((prev) => prev.filter((item) => item.id !== id))
        }, timeout)
      }
      return id
    },
    [],
  )

  const value = useMemo(
    () => ({
      toast,
      dismiss,
      success: (title, description) => toast({ type: 'success', title, description }),
      error: (title, description) => toast({ type: 'error', title, description }),
      info: (title, description) => toast({ type: 'info', title, description }),
      warning: (title, description) => toast({ type: 'warning', title, description }),
    }),
    [toast, dismiss],
  )

  return (
    <ToastContext.Provider value={value}>
      {children}
      <div className="toast-viewport" role="region" aria-label="Notifications" aria-live="polite">
        {items.map((item) => {
          const { Icon, color } = ICONS[item.type] || ICONS.info
          return (
            <div key={item.id} className={`toast-item toast-item--${item.type}`} role="status">
              <Icon size={18} style={{ color, flexShrink: 0, marginTop: 1 }} />
              <div className="toast-body">
                <div className="toast-title">{item.title}</div>
                {item.description && <div className="toast-desc">{item.description}</div>}
              </div>
              {item.action && (
                <button
                  type="button"
                  className="toast-action"
                  onClick={() => {
                    dismiss(item.id)
                    item.action.onClick?.()
                  }}
                >
                  {item.action.label}
                </button>
              )}
              <button
                type="button"
                className="toast-close"
                aria-label="Dismiss notification"
                onClick={() => dismiss(item.id)}
              >
                <X size={15} />
              </button>
            </div>
          )
        })}
      </div>
    </ToastContext.Provider>
  )
}

export function useToast() {
  return useContext(ToastContext)
}
