import { useState, useEffect, useCallback } from 'react'
import {
  AlertTriangle,
  Check,
  Copy,
  FlaskConical,
  KeyRound,
  Radio,
  RefreshCw,
  ScrollText,
  Server,
  Shield,
  Trash2,
  User,
} from 'lucide-react'
import { useConfirm } from '../context/ConfirmContext'
import { useToast } from '../context/ToastContext'

export default function SystemLogsSection({ apiFetch, isAdmin: initialIsAdmin = false }) {
  const confirm = useConfirm()
  const toast = useToast()
  const [isAdmin, setIsAdmin] = useState(initialIsAdmin)
  const [targetUserSub, setTargetUserSub] = useState('')
  const [logs, setLogs] = useState([])
  const [total, setTotal] = useState(0)
  const [summary, setSummary] = useState({
    total_logs: 0,
    auth_issues_count: 0,
    connection_issues_count: 0,
    error_count: 0,
    warning_count: 0,
  })
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState(null)

  // Sync prop changes
  useEffect(() => {
    setIsAdmin(initialIsAdmin)
  }, [initialIsAdmin])

  // Filters
  const [filterMode, setFilterMode] = useState('all') // 'all' | 'auth_only' | 'connection_only' | 'exclude_conn' | 'errors'
  const [serviceFilter, setServiceFilter] = useState('all')
  const [levelFilter, setLevelFilter] = useState('all')
  const [searchQuery, setSearchQuery] = useState('')
  const [autoRefresh, setAutoRefresh] = useState(false)

  // Expanded details row
  const [expandedId, setExpandedId] = useState(null)
  const [copiedId, setCopiedId] = useState(null)

  // Simulate test event state
  const [showSimulate, setShowSimulate] = useState(false)
  const [simLevel, setSimLevel] = useState('ERROR')
  const [simType, setSimType] = useState('auth') // 'auth' | 'connection' | 'sync'
  const [simMessage, setSimMessage] = useState('401 Unauthorized: Garmin session token expired')

  const fetchLogs = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      const params = new URLSearchParams()
      params.set('limit', '150')

      if (filterMode === 'auth_only') {
        params.set('auth_only', 'true')
      } else if (filterMode === 'connection_only') {
        params.set('is_connection', 'true')
      } else if (filterMode === 'exclude_conn') {
        params.set('exclude_connection', 'true')
      } else if (filterMode === 'errors') {
        params.set('level', 'ERROR')
      }

      if (serviceFilter !== 'all') {
        params.set('service', serviceFilter)
      }
      if (levelFilter !== 'all' && filterMode !== 'errors') {
        params.set('level', levelFilter)
      }
      if (searchQuery.trim()) {
        params.set('search', searchQuery.trim())
      }

      if (isAdmin && targetUserSub.trim()) {
        params.set('target_user_sub', targetUserSub.trim())
      }

      const res = await apiFetch(`/api/system/logs?${params.toString()}`)
      if (!res.ok) {
        throw new Error(`Failed to fetch logs (${res.status})`)
      }
      const data = await res.json()
      setLogs(data.logs || [])
      setTotal(data.total || 0)
      if (data.summary) {
        setSummary(data.summary)
      }
      if (data.is_admin !== undefined) {
        setIsAdmin(Boolean(data.is_admin))
      }
    } catch (err) {
      setError(err.message)
    } finally {
      setLoading(false)
    }
  }, [apiFetch, filterMode, serviceFilter, levelFilter, searchQuery, isAdmin, targetUserSub])

  useEffect(() => {
    fetchLogs()
  }, [fetchLogs])

  useEffect(() => {
    if (!autoRefresh) return
    const interval = setInterval(() => {
      fetchLogs()
    }, 8000)
    return () => clearInterval(interval)
  }, [autoRefresh, fetchLogs])

  const handleClearLogs = async () => {
    let confirmMsg = 'Are you sure you want to clear your diagnostic logs?'
    let payload = {}

    if (isAdmin) {
      if (targetUserSub.trim()) {
        confirmMsg = `Are you sure you want to clear diagnostic logs for target: "${targetUserSub.trim()}"?`
        payload = { target_user_sub: targetUserSub.trim() }
      } else {
        confirmMsg = 'Administrator Action: Are you sure you want to clear ALL diagnostic logs across all users and platform subsystems?'
        payload = { all_users: true }
      }
    }

    const ok = await confirm({
      title: 'Clear diagnostic logs?',
      description: confirmMsg,
      confirmLabel: 'Clear Logs',
      tone: 'danger',
    })
    if (!ok) return
    try {
      const res = await apiFetch('/api/system/logs/clear', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })
      if (res.ok) {
        toast.success('Diagnostic logs cleared')
        fetchLogs()
      } else {
        throw new Error(`HTTP ${res.status}`)
      }
    } catch (err) {
      toast.error('Error clearing logs', err.message)
    }
  }

  const handleSimulateSubmit = async (e) => {
    e.preventDefault()
    try {
      let isAuth = false
      let isConn = false
      let category = 'general'

      if (simType === 'auth') {
        isAuth = true
        category = 'auth'
      } else if (simType === 'connection') {
        isConn = true
        category = 'connection'
      } else if (simType === 'sync') {
        category = 'sync'
      }

      const res = await apiFetch('/api/system/logs/test', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          level: simLevel,
          category,
          service: simType === 'auth' ? 'garmin' : simType === 'connection' ? 'garmin' : 'carelink',
          message: simMessage,
          is_auth_issue: isAuth,
          is_connection_issue: isConn,
          details: {
            simulated_at: new Date().toISOString(),
            sample_payload: 'Diagnostic simulation payload',
          },
        }),
      })
      if (res.ok) {
        setShowSimulate(false)
        toast.success('Test diagnostic log emitted')
        fetchLogs()
      }
    } catch (err) {
      toast.error('Simulation error', err.message)
    }
  }

  const copyLog = (log) => {
    const text = `[${log.timestamp}] [${log.level}] [${log.service || 'server'}] ${log.message}\nDetails: ${
      typeof log.details === 'object' ? JSON.stringify(log.details, null, 2) : log.details || 'None'
    }`
    navigator.clipboard.writeText(text)
    setCopiedId(log.id)
    setTimeout(() => setCopiedId(null), 2000)
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '1.15rem' }}>
      {/* Scope Header */}
      <div style={{ display: 'flex', flexWrap: 'wrap', justifyContent: 'space-between', alignItems: 'center', gap: '0.75rem' }}>
        <div>
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.55rem', flexWrap: 'wrap' }}>
            <h3 style={{ margin: 0, fontSize: '1.12rem', color: 'var(--text)' }}>
              {isAdmin ? 'Admin Diagnostic Console' : 'My Diagnostic Logs'}
            </h3>
            {isAdmin && (
              <span
                className="badge-pill"
                style={{
                  background: 'var(--status-info-bg)',
                  color: 'var(--status-info)',
                  borderColor: 'var(--status-info-border)',
                }}
              >
                <Shield size={12} />
                <span>Administrator Mode</span>
              </span>
            )}
          </div>
          <p style={{ margin: '0.25rem 0 0', fontSize: '0.84rem', color: 'var(--text-muted)' }}>
            {isAdmin
              ? 'Cross-tenant diagnostic event stream across all users and platform subsystems.'
              : 'Diagnostic events, synchronization traces, and errors scoped strictly to your account.'}
          </p>
        </div>
      </div>

      {/* Overview & Quick Metrics */}
      <div className="kpi-strip">
        <button
          type="button"
          className="kpi-card"
          onClick={() => setFilterMode('all')}
          style={{
            textAlign: 'left',
            cursor: 'pointer',
            background: filterMode === 'all' ? 'var(--mode-accent-soft)' : 'var(--surface)',
            borderColor: filterMode === 'all' ? 'var(--mode-accent-border)' : 'var(--border)',
          }}
        >
          <span className="kpi-label">
            <ScrollText size={13} /> Total Logs
          </span>
          <span className="kpi-value">{summary.total_logs}</span>
          <span className="kpi-sub">All recorded events</span>
        </button>

        <button
          type="button"
          className="kpi-card"
          onClick={() => setFilterMode('auth_only')}
          style={{
            textAlign: 'left',
            cursor: 'pointer',
            background: filterMode === 'auth_only' || summary.auth_issues_count > 0 ? 'var(--status-danger-bg)' : 'var(--surface)',
            borderColor: filterMode === 'auth_only' || summary.auth_issues_count > 0 ? 'var(--status-danger-border)' : 'var(--border)',
          }}
        >
          <span className="kpi-label" style={{ color: summary.auth_issues_count > 0 ? 'var(--status-danger)' : undefined }}>
            <KeyRound size={13} /> Auth Issues
          </span>
          <span className="kpi-value" style={{ color: summary.auth_issues_count > 0 ? 'var(--status-danger)' : undefined }}>
            {summary.auth_issues_count}
          </span>
          <span className="kpi-sub">Credentials &amp; tokens</span>
        </button>

        <button
          type="button"
          className="kpi-card"
          onClick={() => setFilterMode('connection_only')}
          style={{
            textAlign: 'left',
            cursor: 'pointer',
            background: filterMode === 'connection_only' ? 'var(--status-warn-bg)' : 'var(--surface)',
            borderColor: filterMode === 'connection_only' ? 'var(--status-warn-border)' : 'var(--border)',
          }}
        >
          <span className="kpi-label">
            <Radio size={13} /> Connection (Transient)
          </span>
          <span className="kpi-value">{summary.connection_issues_count}</span>
          <span className="kpi-sub">Timeouts &amp; gateways</span>
        </button>

        <button
          type="button"
          className="kpi-card"
          onClick={() => setFilterMode('errors')}
          style={{
            textAlign: 'left',
            cursor: 'pointer',
            background: filterMode === 'errors' ? 'var(--status-danger-bg)' : 'var(--surface)',
            borderColor: filterMode === 'errors' ? 'var(--status-danger-border)' : 'var(--border)',
          }}
        >
          <span className="kpi-label">
            <AlertTriangle size={13} /> Errors &amp; Warnings
          </span>
          <span className="kpi-value" style={{ color: summary.error_count > 0 ? 'var(--status-danger)' : undefined }}>
            {summary.error_count + summary.warning_count}
          </span>
          <span className="kpi-sub">
            {summary.error_count} errors, {summary.warning_count} warnings
          </span>
        </button>
      </div>

      {/* Filter Toolbar */}
      <div
        style={{
          background: 'var(--surface)',
          border: '1px solid var(--border)',
          borderRadius: 'var(--radius-lg)',
          padding: '0.95rem 1rem',
          display: 'flex',
          flexDirection: 'column',
          gap: '0.8rem',
        }}
      >
        {isAdmin && (
          <div
            style={{
              display: 'flex',
              flexWrap: 'wrap',
              gap: '0.5rem',
              alignItems: 'center',
              padding: '0.6rem 0.85rem',
              background: 'var(--surface-tint)',
              border: '1px solid var(--border)',
              borderRadius: 'var(--radius)',
            }}
          >
            <span style={{ fontSize: '0.8rem', fontWeight: 700, color: 'var(--text-secondary)' }}>
              Target Scope:
            </span>
            <button
              type="button"
              className={`filter-pill${targetUserSub === '' ? ' filter-pill--active' : ''}`}
              onClick={() => setTargetUserSub('')}
            >
              All Users &amp; System
            </button>
            <button
              type="button"
              className={`filter-pill${targetUserSub === 'system' ? ' filter-pill--active' : ''}`}
              onClick={() => setTargetUserSub('system')}
            >
              Platform Only (Unscoped)
            </button>
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.35rem', marginLeft: 'auto', flexWrap: 'wrap' }}>
              <span style={{ fontSize: '0.78rem', color: 'var(--text-muted)' }}>User Sub:</span>
              <input
                type="text"
                className="setup-text-input"
                placeholder="Filter by user sub"
                value={targetUserSub === 'system' ? '' : targetUserSub}
                onChange={(e) => setTargetUserSub(e.target.value)}
                style={{ width: '200px', padding: '0.28rem 0.55rem', fontSize: '0.8rem' }}
              />
              {targetUserSub && (
                <button
                  type="button"
                  className="btn-secondary"
                  onClick={() => setTargetUserSub('')}
                  style={{ padding: '0.25rem 0.55rem', fontSize: '0.75rem' }}
                  title="Reset scope filter"
                >
                  Clear Scope
                </button>
              )}
            </div>
          </div>
        )}

        <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.4rem', alignItems: 'center' }}>
          <span style={{ fontSize: '0.8rem', fontWeight: 600, color: 'var(--text-muted)', marginRight: '0.2rem' }}>
            Quick Filters:
          </span>

          {[
            ['all', 'All Logs'],
            ['auth_only', 'Auth Issues'],
            ['connection_only', 'Connection (Transient)'],
            ['exclude_conn', 'Exclude Transient'],
            ['errors', 'Errors Only'],
          ].map(([key, label]) => (
            <button
              key={key}
              type="button"
              className={`filter-pill${filterMode === key ? ' filter-pill--active' : ''}`}
              onClick={() => setFilterMode(key)}
            >
              {label}
            </button>
          ))}
        </div>

        <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.75rem', alignItems: 'center', justifyContent: 'space-between' }}>
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.55rem', alignItems: 'center', flex: '1 1 auto' }}>
            <input
              type="text"
              className="setup-text-input"
              placeholder="Search log messages or details…"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              style={{ minWidth: '210px', maxWidth: '320px', padding: '0.35rem 0.65rem', fontSize: '0.84rem' }}
            />

            <select
              className="setup-text-input"
              value={serviceFilter}
              onChange={(e) => setServiceFilter(e.target.value)}
              style={{ width: '135px', padding: '0.35rem 0.5rem', fontSize: '0.84rem' }}
            >
              <option value="all">All Services</option>
              <option value="garmin">Garmin</option>
              <option value="carelink">CareLink</option>
              <option value="google_auth">Google Auth</option>
              <option value="server">Server</option>
            </select>

            <select
              className="setup-text-input"
              value={levelFilter}
              onChange={(e) => setLevelFilter(e.target.value)}
              disabled={filterMode === 'errors'}
              style={{ width: '125px', padding: '0.35rem 0.5rem', fontSize: '0.84rem' }}
            >
              <option value="all">All Levels</option>
              <option value="ERROR">ERROR</option>
              <option value="WARNING">WARNING</option>
              <option value="INFO">INFO</option>
              <option value="DEBUG">DEBUG</option>
            </select>
          </div>

          <div style={{ display: 'flex', gap: '0.45rem', alignItems: 'center', flexWrap: 'wrap' }}>
            <label style={{ display: 'flex', alignItems: 'center', gap: '0.35rem', fontSize: '0.8rem', color: 'var(--text-muted)', cursor: 'pointer' }}>
              <input
                type="checkbox"
                checked={autoRefresh}
                onChange={(e) => setAutoRefresh(e.target.checked)}
              />
              Auto-refresh (8s)
            </label>

            <button
              type="button"
              className="btn-secondary"
              onClick={fetchLogs}
              disabled={loading}
            >
              <RefreshCw size={13} className={loading ? 'icon-spin' : ''} />
              <span>{loading ? 'Refreshing…' : 'Refresh'}</span>
            </button>

            <button
              type="button"
              className="btn-secondary"
              onClick={() => setShowSimulate(!showSimulate)}
            >
              <FlaskConical size={13} />
              <span>Simulate</span>
            </button>

            <button type="button" className="btn-danger" onClick={handleClearLogs}>
              <Trash2 size={13} />
              <span>Clear Logs</span>
            </button>
          </div>
        </div>

        {/* Simulation Panel */}
        {showSimulate && (
          <form
            onSubmit={handleSimulateSubmit}
            style={{
              marginTop: '0.35rem',
              padding: '0.85rem',
              background: 'var(--surface-tint)',
              border: '1px solid var(--border)',
              borderRadius: 'var(--radius)',
              display: 'flex',
              flexWrap: 'wrap',
              gap: '0.75rem',
              alignItems: 'flex-end',
            }}
          >
            <div style={{ display: 'flex', flexDirection: 'column', gap: '0.25rem' }}>
              <label style={{ fontSize: '0.74rem', fontWeight: 600, color: 'var(--text-muted)' }}>Issue Category</label>
              <select
                className="setup-text-input"
                value={simType}
                onChange={(e) => {
                  const t = e.target.value
                  setSimType(t)
                  if (t === 'auth') {
                    setSimLevel('ERROR')
                    setSimMessage('401 Unauthorized: Garmin session token expired')
                  } else if (t === 'connection') {
                    setSimLevel('WARNING')
                    setSimMessage('504 Gateway Timeout connecting to Garmin API')
                  } else {
                    setSimLevel('INFO')
                    setSimMessage('Synchronized 32 glucose records from CareLink')
                  }
                }}
                style={{ fontSize: '0.84rem', padding: '0.35rem 0.5rem' }}
              >
                <option value="auth">Authentication Issue (Action Required)</option>
                <option value="connection">Connection Issue (Transient / OK)</option>
                <option value="sync">Standard Sync Event</option>
              </select>
            </div>

            <div style={{ display: 'flex', flexDirection: 'column', gap: '0.25rem' }}>
              <label style={{ fontSize: '0.74rem', fontWeight: 600, color: 'var(--text-muted)' }}>Level</label>
              <select
                className="setup-text-input"
                value={simLevel}
                onChange={(e) => setSimLevel(e.target.value)}
                style={{ fontSize: '0.84rem', padding: '0.35rem 0.5rem' }}
              >
                <option value="ERROR">ERROR</option>
                <option value="WARNING">WARNING</option>
                <option value="INFO">INFO</option>
              </select>
            </div>

            <div style={{ display: 'flex', flexDirection: 'column', gap: '0.25rem', flex: '1 1 240px' }}>
              <label style={{ fontSize: '0.74rem', fontWeight: 600, color: 'var(--text-muted)' }}>Simulated Message</label>
              <input
                type="text"
                className="setup-text-input"
                value={simMessage}
                onChange={(e) => setSimMessage(e.target.value)}
                style={{ fontSize: '0.84rem', padding: '0.35rem 0.55rem', maxWidth: '100%' }}
                required
              />
            </div>

            <div style={{ display: 'flex', gap: '0.4rem' }}>
              <button type="submit" className="btn-primary" style={{ padding: '0.4rem 0.9rem', fontSize: '0.82rem' }}>
                Emit Test Log
              </button>
              <button type="button" className="btn-secondary" onClick={() => setShowSimulate(false)}>
                Cancel
              </button>
            </div>
          </form>
        )}
      </div>

      {error && <div className="error-banner">{error}</div>}

      {/* Log Feed */}
      <div style={{ background: 'var(--surface)', border: '1px solid var(--border)', borderRadius: 'var(--radius-lg)', overflow: 'hidden' }}>
        <div style={{ padding: '0.75rem 1rem', background: 'var(--surface-tint)', borderBottom: '1px solid var(--border)', display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
          <span style={{ fontSize: '0.84rem', fontWeight: 600, color: 'var(--text)' }}>
            Showing <span className="mono-num">{logs.length}</span> of <span className="mono-num">{total}</span> events
          </span>
          {filterMode !== 'all' && (
            <span style={{ fontSize: '0.78rem', color: 'var(--text-muted)' }}>
              Filtered by: <strong>{filterMode.replace('_', ' ')}</strong>
            </span>
          )}
        </div>

        {logs.length === 0 ? (
          <div style={{ padding: '2.5rem 1rem', textAlign: 'center', color: 'var(--text-muted)' }}>
            <ScrollText size={28} style={{ opacity: 0.45, marginBottom: '0.5rem' }} />
            <p style={{ fontWeight: 600, color: 'var(--text)' }}>No log entries match the selected filters.</p>
            <p style={{ fontSize: '0.82rem', marginTop: '0.25rem' }}>
              {filterMode === 'auth_only'
                ? 'No authentication issues recorded. All credentials and sessions are healthy.'
                : 'Try resetting the filters or emitting a test event.'}
            </p>
          </div>
        ) : (
          <div style={{ display: 'flex', flexDirection: 'column' }}>
            {logs.map((item) => {
              const isExpanded = expandedId === item.id
              const isError = item.level === 'ERROR' || item.level === 'CRITICAL'
              const isWarn = item.level === 'WARNING'
              const isAuth = item.is_auth_issue || item.category === 'auth'
              const isConn = item.is_connection_issue

              const levelColor = isError ? 'var(--status-danger)' : isWarn ? 'var(--status-warn)' : 'var(--status-info)'
              const levelBg = isError ? 'var(--status-danger-bg)' : isWarn ? 'var(--status-warn-bg)' : 'var(--status-info-bg)'

              return (
                <div
                  key={item.id}
                  style={{
                    padding: '0.85rem 1rem',
                    borderBottom: '1px solid var(--border-muted)',
                    background: isAuth ? 'var(--status-danger-bg)' : isConn ? 'var(--status-warn-bg)' : 'var(--surface)',
                  }}
                >
                  <div style={{ display: 'flex', alignItems: 'flex-start', justifyContent: 'space-between', gap: '0.75rem' }}>
                    <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: '0.45rem', minWidth: 0, flex: 1 }}>
                      <span
                        className="mono-num"
                        style={{
                          fontSize: '0.68rem',
                          fontWeight: 700,
                          color: levelColor,
                          background: levelBg,
                          padding: '0.14rem 0.45rem',
                          borderRadius: '5px',
                          textTransform: 'uppercase',
                        }}
                      >
                        {item.level}
                      </span>

                      {item.service && <span className="badge-pill">{item.service}</span>}

                      {isAdmin &&
                        (item.user_sub ? (
                          <span className="badge-pill mono-num" title={`Tenant Account: ${item.user_sub}`}>
                            <User size={11} />
                            <span>{item.user_sub}</span>
                          </span>
                        ) : (
                          <span
                            className="badge-pill"
                            title="Unassociated platform / system-level event"
                            style={{
                              color: 'var(--status-warn)',
                              background: 'var(--status-warn-bg)',
                              borderColor: 'var(--status-warn-border)',
                            }}
                          >
                            <Server size={11} />
                            <span>Platform</span>
                          </span>
                        ))}

                      {isAuth && (
                        <span
                          className="badge-pill"
                          title="Authentication or credential failure"
                          style={{
                            color: 'var(--status-danger)',
                            background: 'var(--status-danger-bg)',
                            borderColor: 'var(--status-danger-border)',
                          }}
                        >
                          <KeyRound size={11} />
                          <span>Auth Issue</span>
                        </span>
                      )}

                      {isConn && !isAuth && (
                        <span
                          className="badge-pill"
                          title="Transient network or gateway timeout"
                          style={{
                            color: 'var(--status-ok)',
                            background: 'var(--status-ok-bg)',
                            borderColor: 'var(--status-ok-border)',
                          }}
                        >
                          <Radio size={11} />
                          <span>Connection (OK)</span>
                        </span>
                      )}

                      <span className="mono-num" style={{ fontSize: '0.73rem', color: 'var(--text-muted)', marginLeft: 'auto' }}>
                        {new Date(item.timestamp).toLocaleString()}
                      </span>
                    </div>

                    <div style={{ display: 'flex', gap: '0.35rem', flexShrink: 0 }}>
                      <button
                        type="button"
                        className="btn-secondary"
                        onClick={() => copyLog(item)}
                        style={{ padding: '0.2rem 0.5rem', fontSize: '0.74rem' }}
                        title="Copy log text"
                      >
                        {copiedId === item.id ? <Check size={12} /> : <Copy size={12} />}
                        <span>{copiedId === item.id ? 'Copied' : 'Copy'}</span>
                      </button>

                      {item.details && (
                        <button
                          type="button"
                          className="btn-secondary"
                          onClick={() => setExpandedId(isExpanded ? null : item.id)}
                          style={{ padding: '0.2rem 0.5rem', fontSize: '0.74rem' }}
                        >
                          {isExpanded ? 'Hide Trace' : 'View Trace'}
                        </button>
                      )}
                    </div>
                  </div>

                  <div style={{ marginTop: '0.4rem', fontSize: '0.86rem', color: 'var(--text)', wordBreak: 'break-word' }}>
                    {item.message}
                  </div>

                  {isExpanded && item.details && (
                    <div
                      className="mono-num"
                      style={{
                        marginTop: '0.65rem',
                        background: '#0b0f17',
                        color: '#e2e8f0',
                        border: '1px solid var(--border-strong)',
                        padding: '0.75rem',
                        borderRadius: 'var(--radius-sm)',
                        fontSize: '0.76rem',
                        overflowX: 'auto',
                        maxHeight: '300px',
                      }}
                    >
                      <pre style={{ margin: 0, whiteSpace: 'pre-wrap' }}>
                        {typeof item.details === 'object' ? JSON.stringify(item.details, null, 2) : item.details}
                      </pre>
                    </div>
                  )}
                </div>
              )
            })}
          </div>
        )}
      </div>
    </div>
  )
}
