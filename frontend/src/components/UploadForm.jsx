import { useState, useEffect, useCallback } from 'react'
import { FileSpreadsheet, Info, RefreshCw, Upload, Watch } from 'lucide-react'
import { getModalityMeta, getSportMeta } from '../utils/activityTypes'
import SportIcon from './SportIcon'
import { useToast } from '../context/ToastContext'

const today = () => new Date().toISOString().slice(0, 10)

const FALLBACK_CSV_PROVIDERS = [
  { id: 'carelink', display_name: 'Medtronic CareLink' },
  { id: 'dexcom', display_name: 'Dexcom Clarity' },
  { id: 'tandem', display_name: 'Tandem t:connect' },
]

/**
 * Mode-scoped Upload/Import form:
 * - scope="exercise": Garmin activity picker + Manual FIT/GPX/CSV workout upload
 * - scope="lifestyle": Multi-provider 24h CGM / Pump CSV importer driven by provider manifests
 */
export default function UploadForm({
  onUploaded,
  apiFetch,
  providers = [],
  garminEmail: garminEmailProp,
  garminSessionExpired: garminSessionExpiredProp = false,
  onGarminSessionExpired,
  onReconnectGarmin,
  scope = 'exercise',
  embedded = false,
  onOpenSettings,
}) {
  const toast = useToast()
  const garminProvider = providers.find((p) => p.id === 'garmin')
  const garminEmail = garminProvider?.account_label || garminEmailProp
  const garminSessionExpired = garminProvider
    ? garminProvider.status === 'expired'
    : Boolean(garminSessionExpiredProp)
  const csvProviders = providers.filter((p) => p.capabilities?.includes('csv_import'))
  const csvProviderOptions = csvProviders.length > 0 ? csvProviders : FALLBACK_CSV_PROVIDERS
  const [mode, setMode] = useState(() => {
    if (scope === 'lifestyle') return 'telemetry'
    return garminEmail ? 'garmin' : 'manual'
  })

  useEffect(() => {
    if (scope === 'lifestyle') {
      setMode('telemetry')
    } else {
      setMode((curr) => (curr === 'telemetry' ? (garminEmail ? 'garmin' : 'manual') : curr))
    }
  }, [scope, garminEmail])

  // Form fields
  const [name, setName] = useState('')
  const [date, setDate] = useState(today)
  const [dateSource, setDateSource] = useState(null) // 'fit' | 'garmin' | null
  const [detectedFitMeta, setDetectedFitMeta] = useState(null)
  const [fitFile, setFitFile] = useState(null)
  const [carelinkFile, setCarelinkFile] = useState(null)
  const [gpxFile, setGpxFile] = useState(null)
  const [telemetryFile, setTelemetryFile] = useState(null)
  const [telemetryProvider, setTelemetryProvider] = useState('auto')
  const [uploading, setUploading] = useState(false)
  const [message, setMessage] = useState(null)

  // Garmin activity selection state
  const [activities, setActivities] = useState([])
  const [loadingActivities, setLoadingActivities] = useState(false)
  const [activitiesError, setActivitiesError] = useState(null)
  const [garminAuthExpired, setGarminAuthExpired] = useState(Boolean(garminSessionExpired))
  const [selectedActivityId, setSelectedActivityId] = useState('')

  useEffect(() => {
    setGarminAuthExpired(Boolean(garminSessionExpired))
  }, [garminSessionExpired])

  const fetchGarminActivities = useCallback(async () => {
    if (!garminEmail) return
    setLoadingActivities(true)
    setActivitiesError(null)
    try {
      const res = await apiFetch('/api/garmin/activities?limit=25')
      if (res.status === 401) {
        setGarminAuthExpired(true)
        onGarminSessionExpired?.()
        throw new Error('Garmin Connect session expired. Please reconnect in Settings.')
      }
      if (!res.ok) {
        const err = await res.json().catch(() => ({}))
        throw new Error(err.detail || 'Failed to fetch activities from Garmin')
      }
      setGarminAuthExpired(false)
      const data = await res.json()
      const acts = data.activities || []
      setActivities(acts)

      const firstUnimported = acts.find((a) => !a.already_imported) || acts[0]
      if (firstUnimported && !selectedActivityId) {
        setSelectedActivityId(String(firstUnimported.activity_id))
        setName(firstUnimported.name || 'Activity')
        if (firstUnimported.date) {
          setDate(firstUnimported.date)
          setDateSource('garmin')
        }
      }
    } catch (err) {
      setActivitiesError(err.message)
    } finally {
      setLoadingActivities(false)
    }
  }, [apiFetch, garminEmail, selectedActivityId, onGarminSessionExpired])

  useEffect(() => {
    if (mode === 'garmin' && garminEmail && !garminAuthExpired && activities.length === 0) {
      fetchGarminActivities()
    }
  }, [mode, garminEmail, garminAuthExpired, activities.length, fetchGarminActivities])

  const handleActivitySelect = (activityId) => {
    setSelectedActivityId(activityId)
    const act = activities.find((a) => String(a.activity_id) === String(activityId))
    if (act) {
      setName(act.name || 'Activity')
      if (act.date) {
        setDate(act.date)
        setDateSource('garmin')
      }
    }
  }

  const handleFitChange = async (e) => {
    const file = e.target.files[0] ?? null
    setFitFile(file)
    setDateSource(null)
    setDetectedFitMeta(null)
    if (!file) return

    const form = new FormData()
    form.append('file', file)
    try {
      const res = await apiFetch('/api/activities/parse-fit-date', { method: 'POST', body: form })
      if (res.ok) {
        const parsed = await res.json()
        if (parsed.date) {
          setDate(parsed.date)
          setDateSource('fit')
        }
        if (parsed.sport_type) {
          setDetectedFitMeta(parsed)
        }
      }
    } catch {
      // ignore preview parse errors
    }
  }

  const handleSubmit = async (e) => {
    e.preventDefault()
    setUploading(true)
    setMessage(null)

    try {
      if (mode === 'garmin') {
        if (!selectedActivityId) {
          throw new Error('Please select a Garmin activity to import.')
        }

        const form = new FormData()
        form.append('activity_id', selectedActivityId)
        if (name) form.append('name', name)
        if (date) form.append('date', date)
        if (carelinkFile) form.append('carelink_file', carelinkFile)
        if (gpxFile) form.append('gpx_file', gpxFile)

        const res = await apiFetch('/api/garmin/activities/import', { method: 'POST', body: form })
        if (res.status === 401) {
          setGarminAuthExpired(true)
          onGarminSessionExpired?.()
          throw new Error('Garmin Connect session expired. Please reconnect in Settings.')
        }
        if (!res.ok) {
          const errData = await res.json().catch(() => ({}))
          throw new Error(errData.detail || 'Failed to import Garmin activity')
        }
        const data = await res.json()
        const msg = `Imported "${data.walk?.name || name}" (${data.walk?.date || date})`
        toast.success('Garmin activity imported', msg)
        setName('')
        setDate(today())
        setDateSource(null)
        setCarelinkFile(null)
        setGpxFile(null)
        setSelectedActivityId('')
        onUploaded?.()
      } else if (mode === 'telemetry') {
        if (!telemetryFile) {
          throw new Error('Please choose a CareLink, Dexcom Clarity, or Tandem t:connect CSV file.')
        }
        const form = new FormData()
        form.append('file', telemetryFile)
        form.append('provider', telemetryProvider)
        form.append('tz_offset_mins', String(-new Date().getTimezoneOffset()))

        const res = await apiFetch('/api/telemetry/import', { method: 'POST', body: form })
        const data = await res.json().catch(() => ({}))
        if (!res.ok) {
          throw new Error(data.detail || 'Telemetry CSV import failed')
        }
        const msg = `${data.events_ingested} records (${data.detected_provider?.toUpperCase()}, ${data.source_unit}) across ${data.days_updated} day(s)`
        toast.success('CGM / Pump CSV imported', msg)
        setTelemetryFile(null)
        e.target.reset()
        onUploaded?.()
      } else {
        const form = new FormData()
        form.append('date', date)
        form.append('name', name)
        form.append('files', fitFile)
        if (carelinkFile) form.append('files', carelinkFile)
        if (gpxFile) form.append('files', gpxFile)

        const res = await apiFetch('/api/activities/upload', { method: 'POST', body: form })
        if (!res.ok) {
          const errData = await res.json().catch(() => ({}))
          throw new Error(errData.detail || 'Upload failed')
        }
        const data = await res.json()
        const uploadedCount = data.uploaded?.length ?? 0
        const reusedCount = data.reused?.length ?? 0
        const reusedText = reusedCount ? ` (reused ${reusedCount} CareLink file)` : ''
        toast.success('Activity uploaded', `${uploadedCount} file(s) saved for ${data.date}${reusedText}`)
        setName('')
        setDate(today())
        setDateSource(null)
        setDetectedFitMeta(null)
        setFitFile(null)
        setCarelinkFile(null)
        setGpxFile(null)
        e.target.reset()
        onUploaded?.()
      }
    } catch (err) {
      setMessage(`Error: ${err.message}`)
      toast.error('Import failed', err.message)
    } finally {
      setUploading(false)
    }
  }

  const selectedActivity = activities.find((a) => String(a.activity_id) === String(selectedActivityId))

  const innerContent = (
    <>
      {scope === 'exercise' && (
        <div
          style={{
            display: 'inline-flex',
            gap: '0.25rem',
            background: 'var(--surface-tint)',
            padding: '0.22rem',
            borderRadius: 'var(--radius)',
            border: '1px solid var(--border)',
            marginBottom: '1rem',
          }}
        >
          {garminEmail && (
            <button
              type="button"
              onClick={() => setMode('garmin')}
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: '0.4rem',
                padding: '0.38rem 0.8rem',
                fontSize: '0.82rem',
                borderRadius: '7px',
                border: 'none',
                cursor: 'pointer',
                background: mode === 'garmin' ? 'var(--mode-accent)' : 'transparent',
                color: mode === 'garmin' ? '#ffffff' : 'var(--text-secondary)',
                fontWeight: 600,
              }}
            >
              <Watch size={14} />
              <span>Select from Garmin</span>
            </button>
          )}
          <button
            type="button"
            onClick={() => setMode('manual')}
            style={{
              display: 'inline-flex',
              alignItems: 'center',
              gap: '0.4rem',
              padding: '0.38rem 0.8rem',
              fontSize: '0.82rem',
              borderRadius: '7px',
              border: 'none',
              cursor: 'pointer',
              background: mode === 'manual' ? 'var(--mode-accent)' : 'transparent',
              color: mode === 'manual' ? '#ffffff' : 'var(--text-secondary)',
              fontWeight: 600,
            }}
          >
            <Upload size={14} />
            <span>Upload FIT Activity</span>
          </button>
        </div>
      )}

      {scope === 'exercise' && !garminEmail && (
        <div
          style={{
            padding: '0.7rem 0.9rem',
            background: 'var(--surface-tint)',
            border: '1px solid var(--border)',
            borderRadius: 'var(--radius)',
            fontSize: '0.81rem',
            color: 'var(--text-secondary)',
            marginBottom: '1rem',
            display: 'flex',
            alignItems: 'flex-start',
            gap: '0.55rem',
          }}
        >
          <Info size={16} style={{ color: 'var(--mode-accent)', flexShrink: 0, marginTop: 1 }} />
          <div>
            Connect Garmin Connect in{' '}
            {onOpenSettings ? (
              <button
                type="button"
                className="btn-back"
                style={{ padding: 0, fontSize: '0.81rem' }}
                onClick={() => onOpenSettings('garmin')}
              >
                Settings
              </button>
            ) : (
              <strong>Settings</strong>
            )}{' '}
            to browse and import workouts with one click.
          </div>
        </div>
      )}

      <form onSubmit={handleSubmit} className="upload-form">
        {mode === 'telemetry' ? (
          <>
            <div className="field">
              <label htmlFor="telemetry-provider">Telemetry Source Format</label>
              <select
                id="telemetry-provider"
                className="ui-select"
                value={telemetryProvider}
                onChange={(e) => setTelemetryProvider(e.target.value)}
                style={{ width: '100%' }}
              >
                <option value="auto">
                  Auto-Detect ({csvProviderOptions.map((p) => p.display_name).join(', ')})
                </option>
                {csvProviderOptions.map((p) => (
                  <option key={p.id} value={p.id}>
                    {p.display_name} CSV
                  </option>
                ))}
              </select>
            </div>

            <div className="field">
              <label htmlFor="telemetry-csv">CSV Telemetry File</label>
              <input
                id="telemetry-csv"
                type="file"
                accept=".csv"
                onChange={(e) => setTelemetryFile(e.target.files[0] ?? null)}
                required
              />
              <span className="hint">
                Imports 24-hour CGM readings, boluses, basal rates, carbs, and closed-loop automation states into Lifestyle Daily Timeline, Multi-Day Trends, and overlapping workouts.
              </span>
            </div>

            <button
              type="submit"
              disabled={uploading || !telemetryFile}
              className="btn-primary"
              style={{ width: embedded ? '100%' : 'auto' }}
            >
              <FileSpreadsheet size={15} />
              <span>{uploading ? 'Importing Telemetry…' : 'Import Telemetry CSV'}</span>
            </button>
          </>
        ) : (
          <>
            {mode === 'garmin' && garminEmail ? (
              <div
                className="field"
                style={{
                  background: 'var(--surface-tint)',
                  padding: '0.85rem',
                  borderRadius: 'var(--radius)',
                  border: '1px solid var(--border)',
                }}
              >
                <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '0.45rem' }}>
                  <label htmlFor="garmin-activity-select" style={{ margin: 0 }}>
                    Select Garmin Activity
                  </label>
                  <button
                    type="button"
                    className="btn-secondary"
                    onClick={fetchGarminActivities}
                    disabled={loadingActivities}
                    style={{ padding: '0.24rem 0.6rem', fontSize: '0.75rem' }}
                  >
                    <RefreshCw size={12} className={loadingActivities ? 'icon-spin' : ''} />
                    <span>{loadingActivities ? 'Loading…' : 'Refresh'}</span>
                  </button>
                </div>

                {garminAuthExpired ? (
                  <div
                    style={{
                      padding: '0.85rem',
                      background: 'var(--status-warn-bg)',
                      color: 'var(--text)',
                      border: '1px solid var(--status-warn-border)',
                      borderRadius: 'var(--radius-sm)',
                      fontSize: '0.83rem',
                      display: 'flex',
                      flexDirection: 'column',
                      gap: '0.6rem',
                    }}
                  >
                    <div>
                      <strong>Garmin Connect session expired.</strong> Reconnect your Garmin account to browse and import activities.
                    </div>
                    <div>
                      <button
                        type="button"
                        className="btn-primary"
                        style={{ padding: '0.38rem 0.85rem', fontSize: '0.8rem' }}
                        onClick={() => (onReconnectGarmin ? onReconnectGarmin() : onOpenSettings?.('garmin'))}
                      >
                        Reconnect Garmin
                      </button>
                    </div>
                  </div>
                ) : loadingActivities && activities.length === 0 ? (
                  <div style={{ padding: '0.9rem', textAlign: 'center', color: 'var(--text-muted)', fontSize: '0.84rem' }}>
                    Fetching your recent Garmin activities…
                  </div>
                ) : activitiesError ? (
                  <div
                    style={{
                      padding: '0.7rem',
                      background: 'var(--status-danger-bg)',
                      color: 'var(--status-danger)',
                      border: '1px solid var(--status-danger-border)',
                      borderRadius: 'var(--radius-sm)',
                      fontSize: '0.82rem',
                    }}
                  >
                    {activitiesError}
                  </div>
                ) : activities.length === 0 ? (
                  <div style={{ padding: '0.7rem', color: 'var(--text-muted)', fontSize: '0.84rem' }}>
                    No recent activities found on your Garmin account.
                  </div>
                ) : (
                  <>
                    <select
                      id="garmin-activity-select"
                      className="ui-select"
                      value={selectedActivityId}
                      onChange={(e) => handleActivitySelect(e.target.value)}
                      required
                      style={{ width: '100%' }}
                    >
                      <option value="" disabled>
                        -- Choose an activity from Garmin --
                      </option>
                      {activities.map((act) => (
                        <option key={act.activity_id} value={act.activity_id}>
                          {act.already_imported ? '[Imported] ' : ''}
                          {act.name} — {act.date} ({act.distance_km ? `${act.distance_km} km` : ''}
                          {act.duration_min ? `${act.distance_km ? ', ' : ''}${act.duration_min} min` : ''}) [{act.activity_type}]
                        </option>
                      ))}
                    </select>

                    {selectedActivity && (
                      <div
                        style={{
                          marginTop: '0.65rem',
                          padding: '0.65rem 0.85rem',
                          background: 'var(--surface)',
                          border: '1px solid var(--border)',
                          borderRadius: 'var(--radius-sm)',
                          fontSize: '0.82rem',
                          display: 'grid',
                          gridTemplateColumns: 'repeat(auto-fit, minmax(105px, 1fr))',
                          gap: '0.5rem',
                        }}
                      >
                        <div>
                          <span style={{ color: 'var(--text-muted)', display: 'block', fontSize: '0.7rem' }}>Distance</span>
                          <strong className="mono-num">
                            {selectedActivity.distance_km ? `${selectedActivity.distance_km} km` : '—'}
                          </strong>
                        </div>
                        <div>
                          <span style={{ color: 'var(--text-muted)', display: 'block', fontSize: '0.7rem' }}>Duration</span>
                          <strong className="mono-num">
                            {selectedActivity.duration_min ? `${selectedActivity.duration_min} min` : '—'}
                          </strong>
                        </div>
                        <div>
                          <span style={{ color: 'var(--text-muted)', display: 'block', fontSize: '0.7rem' }}>Avg HR</span>
                          <strong className="mono-num">
                            {selectedActivity.avg_hr ? `${selectedActivity.avg_hr} bpm` : '—'}
                          </strong>
                        </div>
                        <div>
                          <span style={{ color: 'var(--text-muted)', display: 'block', fontSize: '0.7rem' }}>Status</span>
                          <strong style={{ color: selectedActivity.already_imported ? 'var(--status-ok)' : 'var(--mode-accent)' }}>
                            {selectedActivity.already_imported ? 'In library' : 'Ready'}
                          </strong>
                        </div>
                      </div>
                    )}
                  </>
                )}
              </div>
            ) : (
              <div className="field">
                <label htmlFor="walk-fit">Garmin FIT File</label>
                <input id="walk-fit" type="file" accept=".fit" onChange={handleFitChange} required />
                {detectedFitMeta && (
                  <div style={{ display: 'flex', gap: '0.4rem', flexWrap: 'wrap', marginTop: '0.4rem' }}>
                    <span className="badge-pill">
                      <SportIcon sportType={detectedFitMeta.sport_type} size={13} />
                      <span>{getSportMeta(detectedFitMeta.sport_type).label}</span>
                    </span>
                    <span className={`badge-pill ${getModalityMeta(detectedFitMeta.modality).badgeClass}`}>
                      {getModalityMeta(detectedFitMeta.modality).label}
                    </span>
                    {detectedFitMeta.is_indoor && <span className="badge-pill">Indoor / Non-GPS</span>}
                  </div>
                )}
              </div>
            )}

            <div className="field">
              <label htmlFor="walk-name">Activity Name</label>
              <input
                id="walk-name"
                type="text"
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="e.g. Morning Tempo Run, Gym Strength, Hill Walk"
                required={mode === 'garmin'}
              />
            </div>

            <div className="field">
              <label htmlFor="walk-date">Date</label>
              <input
                id="walk-date"
                type="date"
                value={date}
                onChange={(e) => {
                  setDate(e.target.value)
                  setDateSource(null)
                }}
                required
              />
              {dateSource === 'fit' && <span className="hint detected">Detected from FIT file</span>}
              {dateSource === 'garmin' && <span className="hint detected">Detected from Garmin activity</span>}
            </div>

            <div className="field">
              <label htmlFor="walk-carelink">
                CareLink CSV Overlay <span className="optional">(optional)</span>
              </label>
              <input
                id="walk-carelink"
                type="file"
                accept=".csv"
                onChange={(e) => setCarelinkFile(e.target.files[0] ?? null)}
              />
              <span className="hint">Optional if automated CGM sync is enabled or an existing CSV covers this date.</span>
            </div>

            <div className="field">
              <label htmlFor="walk-gpx">
                GPX Route <span className="optional">(optional)</span>
              </label>
              <input
                id="walk-gpx"
                type="file"
                accept=".gpx"
                onChange={(e) => setGpxFile(e.target.files[0] ?? null)}
              />
            </div>

            <button
              type="submit"
              disabled={uploading || (mode === 'garmin' && (!selectedActivityId || loadingActivities))}
              className="btn-primary"
              style={{ width: embedded ? '100%' : 'auto' }}
            >
              <Upload size={15} />
              <span>
                {uploading
                  ? mode === 'garmin'
                    ? 'Importing from Garmin…'
                    : 'Uploading…'
                  : mode === 'garmin'
                    ? 'Import Activity from Garmin'
                    : 'Upload Activity'}
              </span>
            </button>
          </>
        )}
      </form>
      {message && (
        <p className={message.startsWith('Error') ? 'msg-error' : 'msg-ok'} style={{ marginTop: '0.85rem' }}>
          {message}
        </p>
      )}
    </>
  )

  if (embedded) return innerContent

  return (
    <section className="card upload-card" style={{ maxWidth: 640 }}>
      <h2>{scope === 'lifestyle' ? 'Import CGM / Pump CSV' : 'Add Activity'}</h2>
      {innerContent}
    </section>
  )
}
