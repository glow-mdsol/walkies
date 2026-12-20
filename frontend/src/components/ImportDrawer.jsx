import { useEffect } from 'react'
import { Dumbbell, FileSpreadsheet, X } from 'lucide-react'
import UploadForm from './UploadForm'

export default function ImportDrawer({
  open,
  mode = 'exercise', // 'exercise' | 'lifestyle'
  onClose,
  apiFetch,
  providers = [],
  garminEmail,
  garminSessionExpired = false,
  onGarminSessionExpired,
  onReconnectGarmin,
  onUploaded,
  onOpenSettings,
}) {
  useEffect(() => {
    if (!open) return undefined
    const onKey = (e) => {
      if (e.key === 'Escape') onClose()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open, onClose])

  if (!open) return null

  const isLifestyle = mode === 'lifestyle'

  return (
    <div
      className="drawer-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose()
      }}
    >
      <aside
        className="drawer-panel drawer-panel--wide"
        role="dialog"
        aria-modal="true"
        aria-label={isLifestyle ? 'Import CGM or Pump CSV' : 'Add Activity'}
      >
        <div className="drawer-header">
          <h3>
            {isLifestyle ? (
              <FileSpreadsheet size={18} style={{ color: 'var(--lifestyle-accent)' }} />
            ) : (
              <Dumbbell size={18} style={{ color: 'var(--exercise-accent)' }} />
            )}
            <span>{isLifestyle ? 'Import CGM / Pump CSV' : 'Add Activity'}</span>
          </h3>
          <button type="button" className="btn-icon" aria-label="Close import drawer" onClick={onClose}>
            <X size={16} />
          </button>
        </div>

        <div className="drawer-body">
          <UploadForm
            scope={mode}
            embedded
            apiFetch={apiFetch}
            providers={providers}
            garminEmail={garminEmail}
            garminSessionExpired={garminSessionExpired}
            onGarminSessionExpired={onGarminSessionExpired}
            onReconnectGarmin={() => {
              onClose()
              if (onReconnectGarmin) onReconnectGarmin()
              else onOpenSettings?.('garmin')
            }}
            onUploaded={() => {
              onUploaded?.()
              onClose()
            }}
            onOpenSettings={(tab) => {
              onClose()
              onOpenSettings?.(tab)
            }}
          />
        </div>
      </aside>
    </div>
  )
}
