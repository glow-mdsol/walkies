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
  X,
} from 'lucide-react'
import WalkList from './components/WalkList'
import WalkAnalysisView from './components/WalkAnalysisView'
import DailyAggregateView from './components/DailyAggregateView'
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

function getInitialAppMode() {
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
  const [lifestyleTab, setLifestyleTab] = useState('daily') // 'daily' | 'trends'
  const [selectedWalkId, setSelectedWalkId] = useState(null)
  const [returnToMode, setReturnToMode] = useState(null) // 'lifestyle' | null

  // Overlays / Drawers
  const [showSettings, setShowSettings] = useState(false)
  const [settingsTab, setSettingsTab] = useState('clinical')
  const [garminReconnectPrompt, setGarminReconnectPrompt] = useState(false)
  const [garminSessionExpired, setGarminSessionExpired] = useState(false)
  const [showSyncDrawer, setShowSyncDrawer] = useState(false)
  const [importDrawerMode, setImportDrawerMode] = useState(null) // null | 'exercise' | 'lifestyle'

  // Sync State
  const [syncingGarmin, setSyncingGarmin] = useState(false)
  const [syncingCarelink, setSyncingCarelink] = useState(false)
  const [syncingDexcom, setSyncingDexcom] = useState(false)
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
        setGarminSessionExpired(Boolean(data?.garmin_session_expired || data?.garmin_session_status === 'expired'))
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

  useEffect(() => {
    fetchWalks()
    fetchSettings()
  }, [fetchWalks, fetchSettings, idToken])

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

  const handleGarminSync = async () => {
    setSyncingGarmin(true)
    setError(null)
    try {
      const res = await apiFetch('/api/garmin/sync', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(buildSyncRangeBody()),
      })
      const payload = await res.json().catch(() => ({}))
      if (res.status === 401) {
        setGarminSessionExpired(true)
        toast.warning(
          'Garmin Connect session expired',
          'Please reconnect your Garmin account in Settings to resume syncing.',
        )
        return
      }
      if (!res.ok) throw new Error(payload.detail || 'Garmin sync failed')
      setGarminSessionExpired(false)
      const count = payload.imported?.length ?? 0
      const epochsCount = payload.epochs_upserted ?? 0
      if (count > 0 || epochsCount > 0) {
        toast.success(
          'Garmin sync complete',
          `${count} new activity/activities and ${epochsCount} 15-min epochs synced.`,
        )
        fetchWalks()
        setLifestyleRefreshNonce((n) => n + 1)
      } else {
        toast.info('Garmin is up to date', 'No new activities or epochs found in this window.')
      }
    } catch (err) {
      toast.error('Garmin sync failed', err.message || 'Check connection in Settings.')
    } finally {
      setSyncingGarmin(false)
    }
  }

  const handleCarelinkSync = async () => {
    setSyncingCarelink(true)
    setError(null)
    try {
      const res = await apiFetch('/api/carelink/sync', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(buildSyncRangeBody()),
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'CareLink sync failed')
      const count = payload.synced_walks?.length ?? 0
      const eventsCount = payload.events_upserted ?? 0
      if (count > 0 || eventsCount > 0) {
        toast.success(
          'CareLink sync complete',
          `${eventsCount} telemetry events synced and ${count} activity/activities updated.`,
        )
        fetchWalks()
        setLifestyleRefreshNonce((n) => n + 1)
      } else {
        toast.info('CareLink is up to date', 'All activities and daily timelines already match.')
      }
    } catch (err) {
      toast.error('CareLink sync failed', err.message || 'Check CareLink token in Settings.')
    } finally {
      setSyncingCarelink(false)
    }
  }

  const handleDexcomSync = async () => {
    setSyncingDexcom(true)
    setError(null)
    try {
      const res = await apiFetch('/api/dexcom/sync', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(buildSyncRangeBody()),
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'Dexcom sync failed')
      toast.success('Dexcom sync complete', `${payload.events_upserted ?? 0} CGM readings synced.`)
      fetchWalks()
      setLifestyleRefreshNonce((n) => n + 1)
    } catch (err) {
      toast.error('Dexcom sync failed', err.message || 'Check Dexcom Share credentials in Settings.')
    } finally {
      setSyncingDexcom(false)
    }
  }

  const handleSyncAll = async () => {
    const tasks = []
    if (userSettings?.garmin_email && !garminSessionExpired) tasks.push(handleGarminSync())
    if (userSettings?.carelink_email) tasks.push(handleCarelinkSync())
    if (userSettings?.dexcom_username) tasks.push(handleDexcomSync())
    await Promise.allSettled(tasks)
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
    setSelectedWalkId(null)
    setReturnToMode(null)
    setShowSettings(false)
    setShowSyncDrawer(false)
    setImportDrawerMode(null)
    setUserSettings(null)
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
    setSettingsTab(tab)
    setGarminReconnectPrompt(Boolean(options.reconnectGarmin))
    setShowSettings(true)
  }

  const handleOpenGarminReconnect = () => {
    setShowSyncDrawer(false)
    setImportDrawerMode(null)
    openSettingsTab('garmin', { reconnectGarmin: true })
  }

  const isSettingsLoading = idToken && !userSettings
  const isRegistrationRequired = idToken && userSettings && userSettings.updated_at === null
  const isAuthenticatedDashboard = Boolean(idToken && !shareToken && !isSettingsLoading && !isRegistrationRequired)
  const anySyncing = syncingGarmin || syncingCarelink || syncingDexcom
  const hasConnectedProviders = Boolean(
    userSettings?.garmin_email || userSettings?.carelink_email || userSettings?.dexcom_username,
  )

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
              <button
                type="button"
                className={`btn-header-pill${showSyncDrawer ? ' btn-header-pill--active' : ''}`}
                onClick={() => setShowSyncDrawer(true)}
                aria-label="Open provider sync"
              >
                <RefreshCw size={14} className={anySyncing ? 'icon-spin' : ''} />
                <span className="hide-sm">{anySyncing ? 'Syncing' : 'Sync'}</span>
                <span
                  className={`sync-dot${garminSessionExpired ? ' sync-dot--warn' : hasConnectedProviders ? '' : ' sync-dot--idle'}`}
                />
              </button>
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

        {isAuthenticatedDashboard && garminSessionExpired && !showSettings && (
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
                <strong>Garmin Connect session expired.</strong> Reconnect to resume syncing workouts and 15-minute lifestyle epochs.
              </span>
            </span>
            <button type="button" className="btn-primary" style={{ padding: '0.38rem 0.85rem', fontSize: '0.8rem' }} onClick={handleOpenGarminReconnect}>
              Reconnect Garmin
            </button>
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
            onSave={handleSaveSettings}
            isRegistration={false}
            initialTab={settingsTab}
            garminSessionExpired={garminSessionExpired}
            autoOpenGarminReconnect={garminReconnectPrompt}
            onGarminReconnected={() => {
              setGarminSessionExpired(false)
              setGarminReconnectPrompt(false)
              fetchSettings()
              setLifestyleRefreshNonce((n) => n + 1)
            }}
            onBack={() => {
              setShowSettings(false)
              setGarminReconnectPrompt(false)
              fetchSettings()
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
        ) : (
          <DailyAggregateView
            key={`lifestyle-${lifestyleRefreshNonce}`}
            apiFetch={apiFetch}
            userSettings={userSettings}
            activeTab={lifestyleTab}
            onTabChange={setLifestyleTab}
            onSelectWalk={(id) => handleOpenWalk(id, { fromLifestyle: true })}
            onOpenSettings={(tab) =>
              tab === 'garmin' ? handleOpenGarminReconnect() : openSettingsTab(tab || 'clinical')
            }
            onGarminSessionExpired={() => setGarminSessionExpired(true)}
          />
        )}
      </main>

      {/* Slide-Over Drawers */}
      <SyncDrawer
        open={showSyncDrawer}
        onClose={() => setShowSyncDrawer(false)}
        userSettings={userSettings}
        garminSessionExpired={garminSessionExpired}
        syncStartDate={syncStartDate}
        syncEndDate={syncEndDate}
        onStartDateChange={setSyncStartDate}
        onEndDateChange={setSyncEndDate}
        onResetDates={() => {
          setSyncStartDate('')
          setSyncEndDate('')
        }}
        syncingGarmin={syncingGarmin}
        syncingCarelink={syncingCarelink}
        syncingDexcom={syncingDexcom}
        onSyncGarmin={handleGarminSync}
        onSyncCarelink={handleCarelinkSync}
        onSyncDexcom={handleDexcomSync}
        onSyncAll={handleSyncAll}
        onOpenSettings={openSettingsTab}
        onReconnectGarmin={handleOpenGarminReconnect}
      />

      <ImportDrawer
        open={Boolean(importDrawerMode)}
        mode={importDrawerMode || 'exercise'}
        onClose={() => setImportDrawerMode(null)}
        apiFetch={apiFetch}
        garminEmail={userSettings?.garmin_email}
        garminSessionExpired={garminSessionExpired}
        onGarminSessionExpired={() => setGarminSessionExpired(true)}
        onReconnectGarmin={handleOpenGarminReconnect}
        onUploaded={() => {
          fetchWalks()
          setLifestyleRefreshNonce((n) => n + 1)
        }}
        onOpenSettings={openSettingsTab}
      />
    </div>
  )
}
