import { useEffect, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Cpu,
  Upload,
  Watch,
} from 'lucide-react'
import { useConfirm } from '../context/ConfirmContext'
import { useToast } from '../context/ToastContext'

function CategoryIcon({ category, size = 16 }) {
  if (category === 'wearable') return <Watch size={size} />
  if (category === 'pump') return <Cpu size={size} />
  return <Activity size={size} />
}

/**
 * Reusable manifest-driven provider connection card.
 * Supports auth_flow: 'credentials_mfa' | 'credentials_region' | 'credentials' | 'token_upload'.
 */
export default function ProviderIntegrationCard({
  provider,
  apiFetch,
  autoOpenReconnect = false,
  onChanged,
  extraContent = null,
}) {
  const toast = useToast()
  const confirm = useConfirm()

  const status = provider.status || 'disconnected' // 'disconnected' | 'connected' | 'expired'
  const isExpired = status === 'expired'
  const isConnected = status === 'connected'

  const [mode, setMode] = useState(() => {
    if (autoOpenReconnect) return 'form'
    if (status === 'disconnected') return 'form'
    return 'summary'
  }) // 'summary' | 'form' | 'mfa'

  const [identifier, setIdentifier] = useState(() => provider.account_label || '')
  const [password, setPassword] = useState('')
  const [mfaCode, setMfaCode] = useState('')
  const [region, setRegion] = useState(() => provider.config?.region || provider.regions?.[0]?.value || 'ous')
  const [tokenFile, setTokenFile] = useState(null)
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState(null)

  useEffect(() => {
    if (provider.account_label) {
      setIdentifier((prev) => prev || provider.account_label)
    }
    if (provider.config?.region) {
      setRegion(provider.config.region)
    }
  }, [provider.account_label, provider.config?.region])

  useEffect(() => {
    if (autoOpenReconnect) {
      setMode('form')
      setError(null)
    } else if (status === 'disconnected') {
      setMode('form')
    } else {
      setMode((curr) => (curr === 'mfa' ? curr : 'summary'))
    }
  }, [autoOpenReconnect, status])

  const handleConnectSubmit = async (e) => {
    e.preventDefault()
    if (!apiFetch) return
    setSubmitting(true)
    setError(null)
    try {
      let res
      if (provider.auth_flow === 'token_upload') {
        if (!tokenFile) throw new Error('Please choose a token JSON file to upload.')
        const formData = new FormData()
        formData.append('file', tokenFile)
        res = await apiFetch(`/api/providers/${encodeURIComponent(provider.id)}/connect`, {
          method: 'POST',
          body: formData,
        })
      } else {
        const body = {
          email: identifier.trim(),
          username: identifier.trim(),
          password,
        }
        if (provider.auth_flow === 'credentials_region') {
          body.region = region
        }
        res = await apiFetch(`/api/providers/${encodeURIComponent(provider.id)}/connect`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body),
        })
      }

      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || `Failed to connect ${provider.display_name}`)

      if (payload.status === 'mfa_required') {
        setMode('mfa')
        return
      }

      setPassword('')
      setMfaCode('')
      setTokenFile(null)
      setMode('summary')
      toast.success(
        `Connected to ${provider.display_name}`,
        payload.account_label ? `Signed in as ${payload.account_label}` : 'Fresh session established.',
      )
      onChanged?.()
    } catch (err) {
      setError(err.message || `Failed to connect ${provider.display_name}`)
    } finally {
      setSubmitting(false)
    }
  }

  const handleMfaSubmit = async (e) => {
    e.preventDefault()
    if (!apiFetch || !mfaCode.trim()) return
    setSubmitting(true)
    setError(null)
    try {
      const res = await apiFetch(`/api/providers/${encodeURIComponent(provider.id)}/connect`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          email: identifier.trim(),
          username: identifier.trim(),
          mfa_code: mfaCode.trim(),
        }),
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'Verification code failed')

      setPassword('')
      setMfaCode('')
      setMode('summary')
      toast.success(`Connected to ${provider.display_name}`, 'Two-factor session established.')
      onChanged?.()
    } catch (err) {
      setError(err.message || 'Verification failed')
    } finally {
      setSubmitting(false)
    }
  }

  const handleDisconnect = async () => {
    const ok = await confirm({
      title: `Disconnect ${provider.display_name}?`,
      description: `This deletes your cached ${provider.display_name} session tokens. Previously imported data remains intact.`,
      confirmLabel: `Disconnect ${provider.display_name}`,
      tone: 'danger',
    })
    if (!ok) return
    try {
      const res = await apiFetch(`/api/providers/${encodeURIComponent(provider.id)}/disconnect`, {
        method: 'POST',
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'Disconnect failed')
      setIdentifier('')
      setPassword('')
      setMfaCode('')
      setTokenFile(null)
      setMode('form')
      toast.info(`Disconnected from ${provider.display_name}`)
      onChanged?.()
    } catch (err) {
      toast.error('Disconnect failed', err.message)
    }
  }

  return (
    <div
      style={{
        padding: '1.05rem 1.15rem',
        borderRadius: 'var(--radius-lg)',
        border: `1px solid ${isExpired ? 'var(--status-warn-border)' : 'var(--border)'}`,
        background: 'var(--surface)',
        display: 'flex',
        flexDirection: 'column',
        gap: '0.85rem',
      }}
    >
      {/* Card Header */}
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', gap: '0.75rem', flexWrap: 'wrap' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.65rem', minWidth: 0 }}>
          <span className="sport-icon-badge" style={{ width: 34, height: 34 }}>
            <CategoryIcon category={provider.category} size={17} />
          </span>
          <div style={{ minWidth: 0 }}>
            <div style={{ fontWeight: 700, fontSize: '0.96rem', color: 'var(--text)' }}>
              {provider.display_name}
            </div>
            <div className="hint" style={{ margin: 0 }}>
              {provider.description}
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
          <span className="badge-pill">Not Connected</span>
        )}
      </div>

      {/* Connected / Expired Summary Banner */}
      {mode === 'summary' && (isConnected || isExpired) && (
        <div
          style={{
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
            flexWrap: 'wrap',
            gap: '0.75rem',
            padding: '0.85rem 1rem',
            borderRadius: 'var(--radius)',
            background: isExpired ? 'var(--status-warn-bg)' : 'var(--status-ok-bg)',
            border: `1px solid ${isExpired ? 'var(--status-warn-border)' : 'var(--status-ok-border)'}`,
          }}
        >
          <div style={{ display: 'flex', flexDirection: 'column', gap: '0.2rem' }}>
            <span style={{ fontSize: '0.88rem', color: 'var(--text)' }}>
              Account: <strong>{provider.account_label || 'Connected'}</strong>
              {provider.config?.region ? ` (${String(provider.config.region).toUpperCase()})` : ''}
            </span>
            {isExpired && (
              <span style={{ fontSize: '0.8rem', color: 'var(--status-warn)' }}>
                Session expired. Reconnect to refresh tokens without losing any data.
              </span>
            )}
            {provider.last_sync_at && (
              <span className="hint mono-num" style={{ margin: 0 }}>
                Last sync: {new Date(provider.last_sync_at).toLocaleString()}
              </span>
            )}
          </div>

          <div style={{ display: 'flex', gap: '0.45rem', flexWrap: 'wrap' }}>
            <button
              type="button"
              className={isExpired ? 'btn-primary' : 'btn-secondary'}
              onClick={() => {
                setError(null)
                setPassword('')
                setMode('form')
              }}
            >
              {isExpired ? `Reconnect ${provider.display_name}` : 'Reconnect'}
            </button>
            <button type="button" className="btn-danger" onClick={handleDisconnect}>
              Disconnect
            </button>
          </div>
        </div>
      )}

      {/* MFA Step */}
      {mode === 'mfa' && (
        <form onSubmit={handleMfaSubmit} style={{ display: 'flex', flexDirection: 'column', gap: '0.75rem', maxWidth: 400 }}>
          <div
            style={{
              padding: '0.65rem 0.85rem',
              background: 'var(--status-info-bg)',
              border: '1px solid var(--status-info-border)',
              borderRadius: 'var(--radius)',
              color: 'var(--status-info)',
              fontSize: '0.84rem',
            }}
          >
            <strong>Two-Factor Authentication:</strong> Enter the verification code sent by {provider.display_name}.
          </div>
          <div className="field">
            <label htmlFor={`${provider.id}-mfa`}>Verification Code</label>
            <input
              id={`${provider.id}-mfa`}
              type="text"
              className="setup-text-input"
              placeholder="e.g. 123456"
              value={mfaCode}
              onChange={(e) => setMfaCode(e.target.value)}
              autoFocus
              required
            />
          </div>
          <div style={{ display: 'flex', gap: '0.5rem' }}>
            <button type="submit" className="btn-primary" disabled={submitting}>
              {submitting ? 'Verifying…' : 'Submit Code'}
            </button>
            <button
              type="button"
              className="btn-secondary"
              onClick={() => {
                setMode('form')
                setMfaCode('')
                setError(null)
              }}
            >
              Back
            </button>
          </div>
          {error && <p className="msg-error" style={{ margin: 0 }}>{error}</p>}
        </form>
      )}

      {/* Connect / Reconnect Form */}
      {mode === 'form' && (
        <form onSubmit={handleConnectSubmit} style={{ display: 'flex', flexDirection: 'column', gap: '0.75rem', maxWidth: 440 }}>
          {(isConnected || isExpired) && (
            <div
              style={{
                padding: '0.65rem 0.85rem',
                borderRadius: 'var(--radius)',
                background: isExpired ? 'var(--status-warn-bg)' : 'var(--status-info-bg)',
                border: `1px solid ${isExpired ? 'var(--status-warn-border)' : 'var(--status-info-border)'}`,
                color: 'var(--text)',
                fontSize: '0.83rem',
                display: 'flex',
                justifyContent: 'space-between',
                alignItems: 'center',
                gap: '0.5rem',
                flexWrap: 'wrap',
              }}
            >
              <span>
                <strong>{isExpired ? 'Reconnect Expired Session:' : 'Refresh Session:'}</strong>{' '}
                Re-authenticate <strong>{provider.account_label}</strong>.
              </span>
              <button
                type="button"
                className="btn-secondary"
                style={{ padding: '0.2rem 0.55rem', fontSize: '0.75rem' }}
                onClick={() => {
                  setMode('summary')
                  setError(null)
                }}
              >
                Cancel
              </button>
            </div>
          )}

          {provider.connect_help && (
            <p className="hint" style={{ margin: 0 }}>
              {provider.connect_help}
            </p>
          )}

          {provider.auth_flow === 'token_upload' ? (
            <div className="field">
              <label htmlFor={`${provider.id}-token-file`}>Token File (`logindata.json`)</label>
              <input
                id={`${provider.id}-token-file`}
                type="file"
                accept=".json"
                onChange={(e) => {
                  setTokenFile(e.target.files?.[0] ?? null)
                  setError(null)
                }}
                required
              />
            </div>
          ) : (
            <>
              <div className="field">
                <label htmlFor={`${provider.id}-identifier`}>
                  {provider.auth_flow === 'credentials_region' ? 'Username / Email / Phone' : 'Account Email'}
                </label>
                <input
                  id={`${provider.id}-identifier`}
                  type={provider.auth_flow === 'credentials_region' ? 'text' : 'email'}
                  className="setup-text-input"
                  value={identifier}
                  onChange={(e) => {
                    setIdentifier(e.target.value)
                    setError(null)
                  }}
                  placeholder={provider.auth_flow === 'credentials_region' ? 'Account username' : 'you@example.com'}
                  required
                />
              </div>

              <div className="field">
                <label htmlFor={`${provider.id}-password`}>Password</label>
                <input
                  id={`${provider.id}-password`}
                  type="password"
                  className="setup-text-input"
                  value={password}
                  onChange={(e) => {
                    setPassword(e.target.value)
                    setError(null)
                  }}
                  placeholder="Enter password"
                  required
                />
              </div>

              {provider.auth_flow === 'credentials_region' && provider.regions?.length > 0 && (
                <div className="field">
                  <label htmlFor={`${provider.id}-region`}>Server Region</label>
                  <select
                    id={`${provider.id}-region`}
                    className="setup-text-input"
                    value={region}
                    onChange={(e) => setRegion(e.target.value)}
                  >
                    {provider.regions.map((r) => (
                      <option key={r.value} value={r.value}>
                        {r.label}
                      </option>
                    ))}
                  </select>
                </div>
              )}
            </>
          )}

          <button type="submit" className="btn-primary" disabled={submitting}>
            {provider.auth_flow === 'token_upload' && <Upload size={14} />}
            <span>
              {submitting
                ? `Connecting to ${provider.display_name}…`
                : isConnected || isExpired
                  ? `Reconnect ${provider.display_name}`
                  : `Connect ${provider.display_name}`}
            </span>
          </button>

          {error && (
            <div
              style={{
                padding: '0.65rem 0.85rem',
                background: 'var(--status-danger-bg)',
                border: '1px solid var(--status-danger-border)',
                borderRadius: 'var(--radius)',
                color: 'var(--status-danger)',
                fontSize: '0.84rem',
                display: 'flex',
                alignItems: 'center',
                gap: '0.45rem',
              }}
            >
              <AlertTriangle size={15} style={{ flexShrink: 0 }} />
              <span>{error}</span>
            </div>
          )}
        </form>
      )}

      {extraContent}
    </div>
  )
}
