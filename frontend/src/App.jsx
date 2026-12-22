import { useState, useEffect, useCallback } from 'react'
import {
  Activity,
  AlertTriangle,
  ArrowLeft,
  CalendarClock,
  Dumbbell,
  FileSpreadsheet,
  ListChecks,
  LogOut,
  Map,
  Moon,
  Plus,
  RefreshCw,
  Settings,
  Sun,
  TrendingUp,
  UtensilsCrossed,
  X,
} from 'lucide-react'
import WalkList from './components/WalkList'
import WalkAnalysisView from './components/WalkAnalysisView'
import DailyAggregateView from './components/DailyAggregateView'
import FoodLogView from './components/FoodLogView'
import MobileBottomNav from './components/MobileBottomNav'
import UserSettings from './components/UserSettings'
import RouteCompare from './components/RouteCompare'
import LandingPage from './components/LandingPage'
import SyncDrawer from './components/SyncDrawer'
import ImportDrawer from './components/ImportDrawer'
import { useTheme } from './context/ThemeContext'
import { useToast } from './context/ToastContext'

const AUTH_TOKEN_KEY = 'walkies.google.idToken'
const APP_MODE_KEY = 'walkies.appMode'

function parseJwtPayload(token) {
  try {
    const payload = token.split('.')[1]
    const normalized = payload.replace(/-/g, '+').replace(/_/g, '/')
    const decoded = decodeURIComponent(
      atob(normalized)
        .split('')
        .map((c) => `%${`00${c.charCodeAt(0).toString(16)}`.slice(-2)}`)
        .join(''),
    )
    return JSON.parse(decoded)
  } catch {
    return null
  }
}

function isFoodShortcutUrl() {
  try {
    const params = new URLSearchParams(window.location.search)
    return params.get('view') === 'food' || window.location.hash === '#food'
  } catch {
    return false
  }
}

function getInitialAppMode() {
  if (isFoodShortcutUrl()) return 'lifestyle'
  try {
    const saved = window.localStorage.getItem(APP_MODE_KEY)
    if (saved === 'exercise' || saved === 'lifestyle') return saved
  } catch {
    // ignore storage errors
  }
  return 'exercise'
}

export default function App() {
  const { isDark, toggleTheme } = useTheme()
  const toast = useToast()

  const [walks, setWalks] = useState([])
  const [error, setError] = useState(null)
  const [idToken, setIdToken] = useState(() => window.localStorage.getItem(AUTH_TOKEN_KEY) || null)
  const [userProfile, setUserProfile] = useState(() =>
    parseJwtPayload(window.localStorage.getItem(AUTH_TOKEN_KEY) || ''),
  )
  const [userSettings, setUserSettings] = useState(null)

  // Dual-Mode Navigation State
  const [appMode, setAppMode] = useState(getInitialAppMode) // 'exercise' | 'lifestyle'
  const [exerciseTab, setExerciseTab] = useState('activities') // 'activities' | 'routes'
  const [lifestyleTab, setLifestyleTab] = useState(() => (isFoodShortcutUrl() ? 'food' : 'daily')) // 'daily' | 'trends' | 'food'
  const [selectedWalkId, setSelectedWalkId] = useState(null)
  const [returnToMode, setReturnToMode] = useState(null) // 'lifestyle' | null

  // Overlays / Drawers
  const [showSettings, setShowSettings] = useState(false)
  const [settingsTab, setSettingsTab] = useState('clinical')
  const [reconnectProviderId, setReconnectProviderId] = useState(null)
  const [providers, setProviders] = useState([])
  const [showSyncDrawer, setShowSyncDrawer] = useState(false)
  const [importDrawerMode, setImportDrawerMode] = useState(null) // null | 'exercise' | 'lifestyle'

  // Sync State
  const [syncingProviders, setSyncingProviders] = useState({})
  const [syncStartDate, setSyncStartDate] = useState('')
  const [syncEndDate, setSyncEndDate] = useState('')
  const [lifestyleRefreshNonce, setLifestyleRefreshNonce] = useState(0)

  // Public Share State
  const [sharedDailyPayload, setSharedDailyPayload] = useState(null)
  const [shareToken, setShareToken] = useState(() => {
    const params = new URLSearchParams(window.location.search)
    return params.get('share') || null
  })

  // Sync mode attribute onto documentElement & localStorage
  useEffect(() => {
    document.documentElement.dataset.mode = appMode
    try {
      window.localStorage.setItem(APP_MODE_KEY, appMode)
    } catch {
      // ignore storage errors
    }
  }, [appMode])

  useEffect(() => {
    if (!shareToken) {
      setSharedDailyPayload(null)
      return
    }
    fetch(`/api/shared/${encodeURIComponent(shareToken)}/analysis`)
      .then((r) => (r.ok ? r.json() : null))
      .then((data) => {
        if (data && (data.share_type === 'daily' || data.share_type === 'range')) {
          setSharedDailyPayload(data)
        } else {
          setSharedDailyPayload(null)
        }
      })
      .catch(() => setSharedDailyPayload(null))
  }, [shareToken])

  const apiFetch = useCallback(
    (url, options = {}) => {
      if (!idToken) throw new Error('Not authenticated')
      const headers = {
        ...(options.headers || {}),
        Authorization: `Bearer ${idToken}`,
      }
      return fetch(url, { ...options, headers })
    },
    [idToken],
  )

  const fetchProviders = useCallback(() => {
    if (!idToken) {
      setProviders([])
      return
    }
    apiFetch('/api/providers')
      .then(async (r) => {
        if (!r.ok) return null
        return r.json()
      })
      .then((data) => {
        if (Array.isArray(data?.providers)) {
          setProviders(data.providers)
        }
      })
      .catch(() => {})
  }, [apiFetch, idToken])

  const fetchSettings = useCallback(() => {
    if (!idToken) {
      setUserSettings(null)
      return
    }
    apiFetch('/api/user/settings')
      .then(async (r) => {
        if (!r.ok) throw new Error('Could not load user settings')
        return r.json()
      })
      .then((data) => {
        setUserSettings(data)
      })
      .catch((err) => setError(err.message || 'Could not load user settings'))
  }, [apiFetch, idToken])

  const fetchWalks = useCallback(() => {
    if (!idToken) {
      setWalks([])
      return
    }
    apiFetch('/api/activities')
      .then(async (r) => {
        if (r.status === 401) {
          setIdToken(null)
          setUserProfile(null)
          setWalks([])
          setProviders([])
          setSelectedWalkId(null)
          setShowSettings(false)
          setUserSettings(null)
          throw new Error('Session expired. Please sign in again.')
        }
        if (!r.ok) throw new Error('Could not connect to backend')
        return r.json()
      })
      .then(setWalks)
      .catch((err) => setError(err.message || 'Could not connect to backend'))
  }, [apiFetch, idToken])

  const handleGarminSessionExpired = useCallback(() => {
    fetchProviders()
    fetchSettings()
  }, [fetchProviders, fetchSettings])

  useEffect(() => {
    fetchWalks()
    fetchSettings()
    fetchProviders()
  }, [fetchWalks, fetchSettings, fetchProviders, idToken])

  useEffect(() => {
    if (!idToken) {
      window.localStorage.removeItem(AUTH_TOKEN_KEY)
      return
    }
    window.localStorage.setItem(AUTH_TOKEN_KEY, idToken)
  }, [idToken])

  const buildSyncRangeBody = () => {
    const body = {}
    if (syncStartDate) body.start_date = syncStartDate
    if (syncEndDate) body.end_date = syncEndDate
    return body
  }

  const handleProviderSync = async (providerId) => {
    const providerMeta = providers.find((p) => p.id === providerId)
    const displayName = providerMeta?.display_name || providerId
    setSyncingProviders((prev) => ({ ...prev, [providerId]: true }))
    setError(null)
    try {
      const res = await apiFetch(`/api/providers/${encodeURIComponent(providerId)}/sync`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(buildSyncRangeBody()),
      })
      const payload = await res.json().catch(() => ({}))
      if (res.status === 401) {
        fetchProviders()
        fetchSettings()
        toast.warning(
          `${displayName} session expired`,
          `Please reconnect your ${displayName} account in Settings → Integrations to resume syncing.`,
        )
        return
      }
      if (!res.ok) throw new Error(payload.detail || `${displayName} sync failed`)
      fetchProviders()

      const importedCount = payload.imported?.length ?? 0
      const epochsCount = payload.epochs_upserted ?? 0
      const eventsCount = payload.events_upserted ?? 0
      const syncedWalksCount = payload.synced_walks?.length ?? 0
      const parts = []
      if (importedCount > 0) parts.push(`${importedCount} new activity/activities`)
      if (epochsCount > 0) parts.push(`${epochsCount} 15-min epochs`)
      if (eventsCount > 0) parts.push(`${eventsCount} telemetry events`)
      if (syncedWalksCount > 0) parts.push(`${syncedWalksCount} activity overlay(s) updated`)

      if (parts.length > 0) {
        toast.success(`${displayName} sync complete`, `${parts.join(', ')} synced.`)
        fetchWalks()
        setLifestyleRefreshNonce((n) => n + 1)
      } else {
        toast.info(`${displayName} is up to date`, 'No new records found in this window.')
      }
    } catch (err) {
      toast.error(`${displayName} sync failed`, err.message || 'Check connection in Settings → Integrations.')
    } finally {
      setSyncingProviders((prev) => ({ ...prev, [providerId]: false }))
    }
  }

  const handleSyncAll = async () => {
    const activeProviders = providers.filter(
      (p) => p.capabilities?.includes('cloud_sync') && p.status === 'connected',
    )
    await Promise.allSettled(activeProviders.map((p) => handleProviderSync(p.id)))
  }

  const handleLoginSuccess = (credentialResponse) => {
    const token = credentialResponse?.credential
    if (!token) return
    setIdToken(token)
    setUserProfile(parseJwtPayload(token))
    setError(null)
    toast.success('Signed in to Walkies')
  }

  const handleLogout = () => {
    setIdToken(null)
    setUserProfile(null)
    setWalks([])
    setProviders([])
    setSelectedWalkId(null)
    setReturnToMode(null)
    setShowSettings(false)
    setShowSyncDrawer(false)
    setImportDrawerMode(null)
    setUserSettings(null)
    setReconnectProviderId(null)
  }

  const handleSaveSettings = async (updatedSettings) => {
    const res = await apiFetch('/api/user/settings', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(updatedSettings),
    })
    if (!res.ok) {
      const payload = await res.json().catch(() => ({}))
      throw new Error(payload.detail || 'Failed to save settings')
    }
    fetchSettings()
    setShowSettings(false)
    toast.success('Settings saved')
  }

  const handleDeleteAccount = async () => {
    const res = await apiFetch('/api/user/account', { method: 'DELETE' })
    if (!res.ok) {
      const payload = await res.json().catch(() => ({}))
      throw new Error(payload.detail || 'Failed to delete account')
    }
    toast.info('Account deleted')
    handleLogout()
  }

  const handleSwitchMode = (nextMode) => {
    setAppMode(nextMode)
    setShowSettings(false)
    setSelectedWalkId(null)
    setReturnToMode(null)
    if (nextMode === 'lifestyle' && lifestyleTab === 'food') {
      setLifestyleTab('daily')
    }
  }

  const handleOpenFoodLog = () => {
    setAppMode('lifestyle')
    setLifestyleTab('food')
    setShowSettings(false)
    setSelectedWalkId(null)
    setReturnToMode(null)
  }

  const handleOpenWalk = (walkId, options = {}) => {
    if (options.fromLifestyle) {
      setReturnToMode('lifestyle')
      setAppMode('exercise')
    } else {
      setReturnToMode(null)
    }
    setExerciseTab('activities')
    setShowSettings(false)
    setSelectedWalkId(walkId)
  }

  const handleBackFromWalk = () => {
    const prevMode = returnToMode
    setSelectedWalkId(null)
    setReturnToMode(null)
    if (prevMode === 'lifestyle') {
      setAppMode('lifestyle')
    }
  }

  const clearShareToken = () => {
    setShareToken(null)
    const url = new URL(window.location)
    url.searchParams.delete('share')
    window.history.replaceState({}, '', url.pathname + url.search)
  }

  const openSettingsTab = (tab = 'clinical', options = {}) => {
    const isLegacyProviderTab = ['garmin', 'carelink', 'dexcom'].includes(tab)
    setSettingsTab(isLegacyProviderTab ? 'integrations' : tab)
    setReconnectProviderId(options.reconnectProviderId || (isLegacyProviderTab ? tab : null))
    setShowSettings(true)
  }

  const handleOpenProviderReconnect = (providerId) => {
    setShowSyncDrawer(false)
    setImportDrawerMode(null)
    openSettingsTab('integrations', { reconnectProviderId: providerId })
  }

  const isSettingsLoading = idToken && !userSettings
  const isRegistrationRequired = idToken && userSettings && userSettings.updated_at === null
  const isAuthenticatedDashboard = Boolean(idToken && !shareToken && !isSettingsLoading && !isRegistrationRequired)
  const anySyncing = Object.values(syncingProviders).some(Boolean)
  const expiredProviders = providers.filter((p) => p.status === 'expired')
  const hasExpiredProviders = expiredProviders.length > 0
  const hasConnectedProviders = providers.some(
    (p) => p.capabilities?.includes('cloud_sync') && p.connected,
  )
  const garminProvider = providers.find((p) => p.id === 'garmin')

  const userDisplayName = userProfile?.name || userProfile?.email || 'Account'
  const userInitial = String(userDisplayName).trim().charAt(0).toUpperCase() || 'W'

  const shareBadgeLabel = sharedDailyPayload
    ? sharedDailyPayload.share_type === 'range'
      ? 'Shared Multi-Day Trends'
      : 'Shared Daily Timeline'
    : 'Shared Activity'

  return (
    <div className="app">
      {/* Sticky Modern App Header */}
      <header className="app-header">
        <div className="app-header-inner">
          {/* Left: Walkies Brand Wordmark */}
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem', minWidth: 0 }}>
            <button
              type="button"
              className="brand-btn"
              onClick={() => {
                if (shareToken) {
                  clearShareToken()
                } else {
                  setSelectedWalkId(null)
                  setReturnToMode(null)
                  setShowSettings(false)
                }
              }}
              aria-label="Walkies home"
            >
              <span className="brand-mark">
                <Activity size={17} />
              </span>
              <span className="brand-name">Walkies</span>
            </button>

            {shareToken && (
              <>
                <span className="brand-mode-tag">{shareBadgeLabel}</span>
                <button type="button" className="btn-header-pill" onClick={clearShareToken}>
                  <ArrowLeft size={14} />
                  <span className="hide-sm">Home</span>
                </button>
              </>
            )}
          </div>

          {/* Center: Top-Level Mode Switcher Pill (Authenticated Workspace Only) */}
          {isAuthenticatedDashboard && (
            <div className="mode-switcher" role="tablist" aria-label="Workspace Mode">
              <button
                type="button"
                role="tab"
                aria-selected={appMode === 'exercise' && !showSettings}
                className={`mode-switcher-btn mode-switcher-btn--exercise${appMode === 'exercise' && !showSettings ? ' mode-switcher-btn--active' : ''}`}
                onClick={() => handleSwitchMode('exercise')}
              >
                <Dumbbell size={15} />
                <span>Exercise</span>
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={appMode === 'lifestyle' && !showSettings}
                className={`mode-switcher-btn mode-switcher-btn--lifestyle${appMode === 'lifestyle' && !showSettings ? ' mode-switcher-btn--active' : ''}`}
                onClick={() => handleSwitchMode('lifestyle')}
              >
                <CalendarClock size={15} />
                <span>Lifestyle</span>
              </button>
            </div>
          )}

          {/* Right: Compact Utility Cluster */}
          <div className="header-utils">
            {isAuthenticatedDashboard && (
              <>
                <button
                  type="button"
                  className={`btn-header-pill${appMode === 'lifestyle' && lifestyleTab === 'food' && !showSettings ? ' btn-header-pill--active' : ''}`}
                  onClick={handleOpenFoodLog}
                  aria-label="Log food"
                  title="Log food & fueling"
                >
                  <UtensilsCrossed size={14} />
                  <span className="hide-sm">Food</span>
                </button>
                <button
                  type="button"
                  className={`btn-header-pill${showSyncDrawer ? ' btn-header-pill--active' : ''}`}
                  onClick={() => setShowSyncDrawer(true)}
                  aria-label="Open provider sync"
                >
                  <RefreshCw size={14} className={anySyncing ? 'icon-spin' : ''} />
                  <span className="hide-sm">{anySyncing ? 'Syncing' : 'Sync'}</span>
                  <span
                    className={`sync-dot${hasExpiredProviders ? ' sync-dot--warn' : hasConnectedProviders ? '' : ' sync-dot--idle'}`}
                  />
                </button>
              </>
            )}

            <button
              type="button"
              className="btn-icon"
              onClick={toggleTheme}
              aria-label={isDark ? 'Switch to light theme' : 'Switch to dark theme'}
              title={isDark ? 'Switch to light theme' : 'Switch to dark theme'}
            >
              {isDark ? <Sun size={16} /> : <Moon size={16} />}
            </button>

            {isAuthenticatedDashboard && (
              <>
                <button
                  type="button"
                  className={`btn-icon${showSettings ? ' btn-header-pill--active' : ''}`}
                  onClick={() => {
                    if (showSettings) {
                      setShowSettings(false)
                      fetchSettings()
                    } else {
                      openSettingsTab('clinical')
                    }
                  }}
                  aria-label="Settings"
                  title="Settings"
                >
                  <Settings size={16} />
                </button>

                <div className="user-chip" title={userDisplayName}>
                  <span className="user-avatar">{userInitial}</span>
                  <span className="user-chip-name">{userDisplayName}</span>
                </div>

                <button
                  type="button"
                  className="btn-icon"
                  onClick={handleLogout}
                  aria-label="Sign out"
                  title="Sign out"
                >
                  <LogOut size={15} />
                </button>
              </>
            )}

            {isRegistrationRequired && (
              <button type="button" className="btn-header-pill" onClick={handleLogout}>
                <LogOut size={14} />
                <span>Sign out</span>
              </button>
            )}
          </div>
        </div>

        {/* Mode-Scoped Sub-Navigation Bar */}
        {isAuthenticatedDashboard && !showSettings && (
          <div className="mode-subnav">
            <div className="mode-subnav-inner">
              {appMode === 'exercise' ? (
                <>
                  <div className="mode-subnav-tabs" role="navigation" aria-label="Exercise Navigation">
                    <button
                      type="button"
                      className={`mode-subnav-tab${exerciseTab === 'activities' ? ' mode-subnav-tab--active' : ''}`}
                      onClick={() => {
                        setExerciseTab('activities')
                        setSelectedWalkId(null)
                        setReturnToMode(null)
                      }}
                    >
                      <ListChecks size={15} />
                      <span>Activities</span>
                      {walks.length > 0 && (
                        <span className="mono-num" style={{ fontSize: '0.73rem', opacity: 0.78 }}>
                          {walks.length}
                        </span>
                      )}
                    </button>
                    <button
                      type="button"
                      className={`mode-subnav-tab${exerciseTab === 'routes' ? ' mode-subnav-tab--active' : ''}`}
                      onClick={() => {
                        setExerciseTab('routes')
                        setSelectedWalkId(null)
                        setReturnToMode(null)
                      }}
                    >
                      <Map size={15} />
                      <span>Routes</span>
                    </button>
                  </div>

                  <button
                    type="button"
                    className="mode-subnav-cta"
                    onClick={() => setImportDrawerMode('exercise')}
                  >
                    <Plus size={15} />
                    <span>Add Activity</span>
                  </button>
                </>
              ) : (
                <>
                  <div className="mode-subnav-tabs" role="navigation" aria-label="Lifestyle Navigation">
                    <button
                      type="button"
                      className={`mode-subnav-tab${lifestyleTab === 'daily' ? ' mode-subnav-tab--active' : ''}`}
                      onClick={() => setLifestyleTab('daily')}
                    >
                      <CalendarClock size={15} />
                      <span>Daily Timeline</span>
                    </button>
                    <button
                      type="button"
                      className={`mode-subnav-tab${lifestyleTab === 'trends' ? ' mode-subnav-tab--active' : ''}`}
                      onClick={() => setLifestyleTab('trends')}
                    >
                      <TrendingUp size={15} />
                      <span>Multi-Day Trends</span>
                    </button>
                    <button
                      type="button"
                      className={`mode-subnav-tab${lifestyleTab === 'food' ? ' mode-subnav-tab--active' : ''}`}
                      onClick={() => setLifestyleTab('food')}
                    >
                      <UtensilsCrossed size={15} />
                      <span>Food Log</span>
                    </button>
                  </div>

                  <button
                    type="button"
                    className="mode-subnav-cta"
                    onClick={() => setImportDrawerMode('lifestyle')}
                  >
                    <FileSpreadsheet size={15} />
                    <span>Import CGM CSV</span>
                  </button>
                </>
              )}
            </div>
          </div>
        )}
      </header>

      {/* Main Content */}
      <main className="app-main">
        {error && (
          <div className="error-banner" role="alert">
            <span>{error}</span>
            <button
              type="button"
              className="toast-close"
              aria-label="Dismiss error"
              onClick={() => setError(null)}
            >
              <X size={15} />
            </button>
          </div>
        )}

        {isAuthenticatedDashboard && hasExpiredProviders && !showSettings && (
          <div
            role="status"
            style={{
              padding: '0.7rem 1rem',
              background: 'var(--status-warn-bg)',
              border: '1px solid var(--status-warn-border)',
              borderRadius: 'var(--radius-lg)',
              color: 'var(--text)',
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'space-between',
              gap: '0.75rem',
              flexWrap: 'wrap',
              fontSize: '0.85rem',
            }}
          >
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: '0.5rem' }}>
              <AlertTriangle size={16} style={{ color: 'var(--status-warn)', flexShrink: 0 }} />
              <span>
                <strong>
                  {expiredProviders.map((p) => p.display_name).join(', ')}{' '}
                  {expiredProviders.length === 1 ? 'session expired.' : 'sessions expired.'}
                </strong>{' '}
                Reconnect to resume automatic syncing.
              </span>
            </span>
            <div style={{ display: 'flex', gap: '0.45rem', flexWrap: 'wrap' }}>
              {expiredProviders.map((p) => (
                <button
                  key={p.id}
                  type="button"
                  className="btn-primary"
                  style={{ padding: '0.38rem 0.85rem', fontSize: '0.8rem' }}
                  onClick={() => handleOpenProviderReconnect(p.id)}
                >
                  Reconnect {p.display_name}
                </button>
              ))}
            </div>
          </div>
        )}

        {shareToken ? (
          sharedDailyPayload ? (
            <DailyAggregateView
              shareToken={shareToken}
              sharedInitialData={sharedDailyPayload}
              userSettings={sharedDailyPayload.user_settings}
              apiFetch={null}
            />
          ) : (
            <WalkAnalysisView shareToken={shareToken} insulinProfile={null} apiFetch={null} />
          )
        ) : !idToken ? (
          <LandingPage
            onLoginSuccess={handleLoginSuccess}
            onLoginError={() => setError('Google login failed')}
            onOpenShare={(code) => setShareToken(code)}
          />
        ) : isSettingsLoading ? (
          <div className="empty">Loading your Walkies profile…</div>
        ) : isRegistrationRequired ? (
          <UserSettings
            userSettings={userSettings}
            onSave={handleSaveSettings}
            isRegistration={true}
            apiFetch={apiFetch}
          />
        ) : showSettings ? (
          <UserSettings
            userSettings={userSettings}
            providers={providers}
            onSave={handleSaveSettings}
            isRegistration={false}
            initialTab={settingsTab}
            reconnectProviderId={reconnectProviderId}
            onProvidersChanged={() => {
              setReconnectProviderId(null)
              fetchProviders()
              fetchSettings()
              setLifestyleRefreshNonce((n) => n + 1)
            }}
            onBack={() => {
              setShowSettings(false)
              setReconnectProviderId(null)
              fetchSettings()
              fetchProviders()
            }}
            onDeleteAccount={handleDeleteAccount}
            apiFetch={apiFetch}
          />
        ) : appMode === 'exercise' ? (
          selectedWalkId ? (
            <WalkAnalysisView
              walkId={selectedWalkId}
              insulinProfile={userSettings?.insulin_profile}
              userSettings={userSettings}
              apiFetch={apiFetch}
              onRenamed={fetchWalks}
              onBack={handleBackFromWalk}
              backLabel={returnToMode === 'lifestyle' ? 'Back to Lifestyle Daily' : 'Back to Activities'}
            />
          ) : exerciseTab === 'routes' ? (
            <RouteCompare apiFetch={apiFetch} onSelectWalk={(id) => handleOpenWalk(id)} />
          ) : (
            <WalkList
              walks={walks}
              onDeleted={fetchWalks}
              onView={(id) => handleOpenWalk(id)}
              apiFetch={apiFetch}
              glucoseUnit={userSettings?.glucose_unit || 'mmol/L'}
              onAddActivity={() => setImportDrawerMode('exercise')}
            />
          )
        ) : lifestyleTab === 'food' ? (
          <FoodLogView
            apiFetch={apiFetch}
            onFoodChanged={() => setLifestyleRefreshNonce((n) => n + 1)}
          />
        ) : (
          <DailyAggregateView
            key={`lifestyle-${lifestyleRefreshNonce}`}
            apiFetch={apiFetch}
            userSettings={userSettings}
            activeTab={lifestyleTab}
            onTabChange={setLifestyleTab}
            onSelectWalk={(id) => handleOpenWalk(id, { fromLifestyle: true })}
            onOpenSettings={(tab) =>
              tab === 'garmin' ? handleOpenProviderReconnect('garmin') : openSettingsTab(tab || 'clinical')
            }
            onGarminSessionExpired={handleGarminSessionExpired}
            onOpenFoodLog={handleOpenFoodLog}
          />
        )}
      </main>

      {isAuthenticatedDashboard && (
        <MobileBottomNav
          activeSection={
            showSettings
              ? null
              : appMode === 'exercise'
                ? 'exercise'
                : lifestyleTab === 'food'
                  ? 'food'
                  : 'lifestyle'
          }
          onSelectExercise={() => handleSwitchMode('exercise')}
          onSelectLifestyle={() => handleSwitchMode('lifestyle')}
          onSelectFood={handleOpenFoodLog}
        />
      )}

      {/* Slide-Over Drawers */}
      <SyncDrawer
        open={showSyncDrawer}
        onClose={() => setShowSyncDrawer(false)}
        providers={providers}
        syncStartDate={syncStartDate}
        syncEndDate={syncEndDate}
        onStartDateChange={setSyncStartDate}
        onEndDateChange={setSyncEndDate}
        onResetDates={() => {
          setSyncStartDate('')
          setSyncEndDate('')
        }}
        syncingProviders={syncingProviders}
        onSyncProvider={handleProviderSync}
        onSyncAll={handleSyncAll}
        onOpenSettings={openSettingsTab}
        onReconnectProvider={handleOpenProviderReconnect}
      />

      <ImportDrawer
        open={Boolean(importDrawerMode)}
        mode={importDrawerMode || 'exercise'}
        onClose={() => setImportDrawerMode(null)}
        apiFetch={apiFetch}
        providers={providers}
        garminEmail={garminProvider?.account_label || userSettings?.garmin_email}
        garminSessionExpired={garminProvider?.status === 'expired'}
        onGarminSessionExpired={handleGarminSessionExpired}
        onReconnectGarmin={() => handleOpenProviderReconnect('garmin')}
        onUploaded={() => {
          fetchWalks()
          setLifestyleRefreshNonce((n) => n + 1)
        }}
        onOpenSettings={openSettingsTab}
      />
    </div>
  )
}
