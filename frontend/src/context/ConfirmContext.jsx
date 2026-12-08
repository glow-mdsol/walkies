import { createContext, useCallback, useContext, useEffect, useRef, useState } from 'react'
import { AlertTriangle } from 'lucide-react'

const ConfirmContext = createContext(() => Promise.resolve(false))

export function ConfirmProvider({ children }) {
  const [dialog, setDialog] = useState(null)
  const resolverRef = useRef(null)

  const closeWith = useCallback((result) => {
    setDialog(null)
    if (resolverRef.current) {
      const resolve = resolverRef.current
      resolverRef.current = null
      resolve(result)
    }
  }, [])

  const confirm = useCallback((options) => {
    const normalized =
      typeof options === 'string'
        ? { title: 'Confirm Action', description: options }
        : options || {}
    return new Promise((resolve) => {
      resolverRef.current = resolve
      setDialog({
        title: normalized.title || 'Confirm Action',
        description: normalized.description || '',
        confirmLabel: normalized.confirmLabel || 'Confirm',
        cancelLabel: normalized.cancelLabel || 'Cancel',
        tone: normalized.tone || 'danger',
      })
    })
  }, [])

  useEffect(() => {
    if (!dialog) return undefined
    const handleKey = (e) => {
      if (e.key === 'Escape') closeWith(false)
    }
    window.addEventListener('keydown', handleKey)
    return () => window.removeEventListener('keydown', handleKey)
  }, [dialog, closeWith])

  return (
    <ConfirmContext.Provider value={confirm}>
      {children}
      {dialog && (
        <div
          className="modal-overlay"
          role="presentation"
          onClick={(e) => {
            if (e.target === e.currentTarget) closeWith(false)
          }}
        >
          <div className="modal-panel" role="alertdialog" aria-modal="true" aria-labelledby="confirm-dialog-title">
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem' }}>
              {dialog.tone === 'danger' && (
                <span
                  style={{
                    width: 34,
                    height: 34,
                    borderRadius: 10,
                    background: 'var(--status-danger-bg)',
                    color: 'var(--status-danger)',
                    display: 'inline-flex',
                    alignItems: 'center',
                    justifyContent: 'center',
                    flexShrink: 0,
                  }}
                >
                  <AlertTriangle size={18} />
                </span>
              )}
              <h3 id="confirm-dialog-title">{dialog.title}</h3>
            </div>
            {dialog.description && <p className="modal-copy">{dialog.description}</p>}
            <div className="modal-actions">
              <button type="button" className="btn-secondary" onClick={() => closeWith(false)}>
                {dialog.cancelLabel}
              </button>
              <button
                type="button"
                className={dialog.tone === 'danger' ? 'btn-danger-solid' : 'btn-primary'}
                onClick={() => closeWith(true)}
                autoFocus
              >
                {dialog.confirmLabel}
              </button>
            </div>
          </div>
        </div>
      )}
    </ConfirmContext.Provider>
  )
}

export function useConfirm() {
  return useContext(ConfirmContext)
}
