import { useEffect } from 'react'
import { Activity, AlertTriangle, CheckCircle2, CloudOff, Cpu, RefreshCw, Settings, Watch, X } from 'lucide-react'

const PRESET_DAYS = [3, 7, 14, 30]

function isoDaysAgo(days) {
  const d = new Date()
  d.setDate(d.getDate() - days)
  return d.toISOString().slice(0, 10)
}

function getProviderIcon(category) {
  if (category === 'wearable') return Watch
  if (category === 'pump') return Cpu
  return Activity
}

export default function SyncDrawer({
  open,
  onClose,
  providers = [],
  syncStartDate,
  syncEndDate,
  onStartDateChange,
  onEndDateChange,
  onResetDates,
  syncingProviders = {},
  onSyncProvider,
  onSyncAll,
  onOpenSettings,
  onReconnectProvider,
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

  const cloudProviders = providers.filter((p) => p.capabilities?.includes('cloud_sync'))
  const connectedCount = cloudProviders.filter((p) => p.connected).length
  const syncableCount = cloudProviders.filter((p) => p.status === 'connected').length
  const anySyncing = Object.values(syncingProviders).some(Boolean)

  const applyPreset = (days) => {
    onStartDateChange(isoDaysAgo(days))
    onEndDateChange(new Date().toISOString().slice(0, 10))
  }

  return (
    <div
      className="drawer-backdrop"
      role="presentation"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose()
      }}
    >
      <aside className="drawer-panel" role="dialog" aria-modal="true" aria-label="Provider Sync Center">
        <div className="drawer-header">
          <h3>
            <RefreshCw size={17} className={anySyncing ? 'icon-spin' : ''} style={{ color: 'var(--mode-accent)' }} />
            <span>Provider Sync</span>
          </h3>
          <button type="button" className="btn-icon" aria-label="Close sync drawer" onClick={onClose}>
            <X size={16} />
          </button>
        </div>

        <div className="drawer-body">
          {connectedCount === 0 ? (
            <div
              style={{
                padding: '1.25rem',
                borderRadius: 'var(--radius-lg)',
                background: 'var(--surface-tint)',
                border: '1px solid var(--border)',
                display: 'flex',
                flexDirection: 'column',
                alignItems: 'flex-start',
                gap: '0.75rem',
              }}
            >
              <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', fontWeight: 700, color: 'var(--text)' }}>
                <CloudOff size={18} style={{ color: 'var(--text-muted)' }} />
                <span>No Cloud Providers Connected</span>
              </div>
              <p className="hint" style={{ margin: 0, fontSize: '0.84rem' }}>
                Connect your wearable, CGM, or pump accounts in Settings → Integrations to pull workouts, 15-minute lifestyle epochs, and glycemic telemetry automatically.
              </p>
              <button
                type="button"
                className="btn-primary"
                onClick={() => {
                  onClose()
                  onOpenSettings('integrations')
                }}
              >
                <Settings size={15} />
                <span>Connect Providers in Settings</span>
              </button>
            </div>
          ) : (
            <>
              <div
                style={{
                  padding: '0.95rem 1rem',
                  borderRadius: 'var(--radius-lg)',
                  background: 'var(--surface-tint)',
                  border: '1px solid var(--border)',
                  display: 'flex',
                  flexDirection: 'column',
                  gap: '0.7rem',
                }}
              >
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.5rem' }}>
                  <span style={{ fontSize: '0.82rem', fontWeight: 700, color: 'var(--text)' }}>
                    Lookback Window
                  </span>
                  <div style={{ display: 'flex', gap: '0.3rem' }}>
                    {PRESET_DAYS.map((d) => (
                      <button
                        key={d}
                        type="button"
                        className="filter-pill"
                        onClick={() => applyPreset(d)}
                        style={{ padding: '0.18rem 0.55rem', fontSize: '0.74rem' }}
                      >
                        {d}d
                      </button>
                    ))}
                  </div>
                </div>

                <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: '0.55rem' }}>
                  <div className="field">
                    <label htmlFor="sync-start-date" style={{ fontSize: '0.74rem' }}>Start Date</label>
                    <input
                      id="sync-start-date"
                      type="date"
                      value={syncStartDate}
                      onChange={(e) => onStartDateChange(e.target.value)}
                    />
                  </div>
                  <div className="field">
                    <label htmlFor="sync-end-date" style={{ fontSize: '0.74rem' }}>End Date</label>
                    <input
                      id="sync-end-date"
                      type="date"
                      value={syncEndDate}
                      onChange={(e) => onEndDateChange(e.target.value)}
                    />
                  </div>
                </div>

                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                  <span className="hint" style={{ margin: 0 }}>
                    Default 7 days (up to 30 days per sync).
                  </span>
                  {(syncStartDate || syncEndDate) && (
                    <button
                      type="button"
                      className="btn-secondary"
                      onClick={onResetDates}
                      style={{ padding: '0.2rem 0.55rem', fontSize: '0.74rem' }}
                    >
                      Reset (7d)
                    </button>
                  )}
                </div>
              </div>

              {syncableCount > 1 && (
                <button
                  type="button"
                  className="btn-primary"
                  style={{ width: '100%' }}
                  disabled={anySyncing}
                  onClick={onSyncAll}
                >
                  <RefreshCw size={15} className={anySyncing ? 'icon-spin' : ''} />
                  <span>{anySyncing ? 'Syncing Connected Providers…' : `Sync All (${syncableCount} Active Providers)`}</span>
                </button>
              )}

              <div style={{ display: 'flex', flexDirection: 'column', gap: '0.65rem' }}>
                {cloudProviders.map((provider) => {
                  const Icon = getProviderIcon(provider.category)
                  const isSyncing = Boolean(syncingProviders[provider.id])
                  const isExpired = provider.status === 'expired'
                  const isConnected = provider.connected
                  const subtitle = isConnected
                    ? `${provider.account_label || 'Connected'}${provider.config?.region ? ` (${String(provider.config.region).toUpperCase()})` : ''}`
                    : 'Not connected'

                  return (
                    <div
                      key={provider.id}
                      style={{
                        padding: '0.85rem 0.95rem',
                        borderRadius: 'var(--radius-lg)',
                        background: isExpired ? 'var(--status-warn-bg)' : 'var(--surface)',
                        border: `1px solid ${isExpired ? 'var(--status-warn-border)' : 'var(--border)'}`,
                        display: 'flex',
                        flexDirection: 'column',
                        gap: '0.55rem',
                      }}
                    >
                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', gap: '0.5rem' }}>
                        <div style={{ display: 'flex', gap: '0.6rem', alignItems: 'center', minWidth: 0 }}>
                          <span className="sport-icon-badge" style={{ width: 32, height: 32 }}>
                            <Icon size={16} />
                          </span>
                          <div style={{ minWidth: 0 }}>
                            <div style={{ fontWeight: 700, fontSize: '0.88rem', color: 'var(--text)' }}>
                              {provider.display_name}
                            </div>
                            <div style={{ fontSize: '0.75rem', color: 'var(--text-muted)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                              {subtitle}
                            </div>
                          </div>
                        </div>
                        {isExpired ? (
                          <span className="badge-pill" style={{ background: 'var(--status-danger-bg)', color: 'var(--status-danger)', borderColor: 'var(--status-danger-border)' }}>
                            <AlertTriangle size={12} /> Session Expired
                          </span>
                        ) : isConnected ? (
                          <span className="badge-pill" style={{ background: 'var(--status-ok-bg)', color: 'var(--status-ok)', borderColor: 'var(--status-ok-border)' }}>
                            <CheckCircle2 size={12} /> Connected
                          </span>
                        ) : (
                          <span className="badge-pill">Disconnected</span>
                        )}
                      </div>

                      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.5rem' }}>
                        <span className="hint" style={{ margin: 0 }}>
                          {isExpired
                            ? 'Session expired — reconnect to resume syncing'
                            : provider.description}
                        </span>
                        {isExpired ? (
                          <button
                            type="button"
                            className="btn-primary"
                            onClick={() => {
                              onClose()
                              onReconnectProvider?.(provider.id)
                            }}
                            style={{ padding: '0.32rem 0.72rem', fontSize: '0.78rem', flexShrink: 0 }}
                          >
                            Reconnect
                          </button>
                        ) : isConnected ? (
                          <button
                            type="button"
                            className="btn-secondary"
                            disabled={isSyncing}
                            onClick={() => onSyncProvider?.(provider.id)}
                            style={{ flexShrink: 0 }}
                          >
                            <RefreshCw size={13} className={isSyncing ? 'icon-spin' : ''} />
                            <span>{isSyncing ? 'Syncing…' : 'Sync'}</span>
                          </button>
                        ) : (
                          <button
                            type="button"
                            className="btn-ghost"
                            onClick={() => {
                              onClose()
                              onReconnectProvider?.(provider.id)
                            }}
                            style={{ padding: '0.28rem 0.65rem', fontSize: '0.78rem', flexShrink: 0 }}
                          >
                            Connect
                          </button>
                        )}
                      </div>
                    </div>
                  )
                })}
              </div>
            </>
          )}
        </div>
      </aside>
    </div>
  )
}
