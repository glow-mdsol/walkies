import { useCallback, useEffect, useMemo, useState } from 'react'
import {
  ResponsiveContainer,
  BarChart,
  LineChart,
  Line,
  Area,
  CartesianGrid,
  XAxis,
  YAxis,
  Tooltip,
  Legend,
  Bar,
  ComposedChart,
  Cell,
  ReferenceLine,
} from 'recharts'
import {
  MapContainer,
  TileLayer,
  Polyline,
  CircleMarker,
  Tooltip as LeafletTooltip,
} from 'react-leaflet'
import {
  mmolToDisplay,
  mmolDeltaToDisplay,
  formatGlucose,
  formatGlucoseDelta,
  formatGlucoseSlope,
} from '../utils/glucoseUnits'
import {
  AlertTriangle,
  ArrowLeft,
  HeartPulse,
  Home,
  Info,
  Link2,
  MapPin,
  Pencil,
  Star,
  UtensilsCrossed,
} from 'lucide-react'
import {
  MODALITY_OPTIONS,
  formatCadence,
  formatOrderPatternLabel,
  formatPaceMinKm,
  formatPowerW,
  getModalityMeta,
  getSportMeta,
} from '../utils/activityTypes'
import SportIcon from './SportIcon'
import SharePopover from './SharePopover'
import { useChartTheme } from '../context/ThemeContext'
import { useToast } from '../context/ToastContext'

function buildIobFn(profile) {
  const onset_s = profile.onsetMins * 60
  const earlyEnd_s = onset_s + profile.earlyActionMins * 60
  const peak_s = ((profile.peakMinHours + profile.peakMaxHours) / 2) * 3600
  const duration_s = ((profile.durationMinHours + profile.durationMaxHours) / 2) * 3600

  function activity(t) {
    if (t <= onset_s || t >= duration_s) return 0
    const earlySpan = earlyEnd_s - onset_s
    const riseSpan = peak_s - earlyEnd_s
    const fallSpan = duration_s - peak_s
    if (earlySpan <= 0 || fallSpan <= 0) {
      if (peak_s <= onset_s) return 0
      if (t <= peak_s) return (t - onset_s) / (peak_s - onset_s)
      return (duration_s - t) / (duration_s - peak_s)
    }
    if (t <= earlyEnd_s) return 0.5 * (t - onset_s) / earlySpan
    if (riseSpan > 0 && t <= peak_s) return 0.5 + 0.5 * (t - earlyEnd_s) / riseSpan
    return (duration_s - t) / fallSpan
  }

  const N = 600
  const dt = duration_s / N
  const acts = Array.from({ length: N + 1 }, (_, i) => activity(i * dt))
  const suffix = new Float64Array(N + 2)
  for (let i = N - 1; i >= 0; i--) {
    suffix[i] = suffix[i + 1] + (acts[i] + acts[i + 1]) * 0.5 * dt
  }
  const totalArea = suffix[0]
  if (totalArea < 1e-9) return () => 0

  return function iob(t_s) {
    if (t_s <= 0) return 1
    if (t_s >= duration_s) return 0
    const idxF = t_s / dt
    const idx = Math.min(N - 1, Math.floor(idxF))
    const frac = idxF - idx
    const partialArea = frac * (acts[idx] + acts[idx + 1]) * 0.5 * dt
    return (suffix[idx] - partialArea) / totalArea
  }
}

function fmt(value, digits = 1, suffix = '') {
  if (value == null || Number.isNaN(value)) return 'n/a'
  return `${Number(value).toFixed(digits)}${suffix}`
}

function Stat({ label, value }) {
  return (
    <article className="stat-card">
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
    </article>
  )
}

function ChartCard({ title, description, children, empty }) {
  return (
    <section className="card chart-card">
      <div className="chart-card-header">
        <h2>{title}</h2>
        {description ? (
          <span className="chart-card-info" tabIndex={0} aria-label={description}>
            ?
            <span className="chart-card-tooltip" role="tooltip">{description}</span>
          </span>
        ) : null}
      </div>
      {empty ? <p className="empty">{empty}</p> : <div className="chart-wrap">{children}</div>}
    </section>
  )
}

function num(value, digits = 1) {
  if (value == null || Number.isNaN(value)) return ''
  return Number(value).toFixed(digits)
}

function avgOrNull(values) {
  const clean = values.filter((v) => v != null && !Number.isNaN(Number(v))).map(Number)
  if (!clean.length) return null
  return clean.reduce((a, b) => a + b, 0) / clean.length
}

function bucketSeries(rows, maxPoints) {
  if (!Array.isArray(rows) || rows.length <= maxPoints) return rows
  const bucketSize = Math.ceil(rows.length / maxPoints)
  const reduced = []
  for (let i = 0; i < rows.length; i += bucketSize) {
    const chunk = rows.slice(i, i + bucketSize)
    reduced.push({
      distance_km: avgOrNull(chunk.map((r) => r.distance_km)),
      temp_c: avgOrNull(chunk.map((r) => r.temp_c)),
      apparent_c: avgOrNull(chunk.map((r) => r.apparent_c)),
      wind_kph: avgOrNull(chunk.map((r) => r.wind_kph)),
      headwind_kph: avgOrNull(chunk.map((r) => r.headwind_kph)),
    })
  }
  return reduced
}

function buildDistanceDomain(distances, fallback = [0, 1]) {
  const clean = distances.filter((v) => v != null)
  if (!clean.length) return fallback

  const min = Math.min(...clean)
  const max = Math.max(...clean)
  const span = Math.max(max - min, 0.2)
  const buffer = span * 0.05
  return [min - buffer, max + buffer]
}

function buildDistanceTicks(domain) {
  const [start, end] = domain
  if (end <= start) return [start]

  const count = 7
  const step = (end - start) / (count - 1)
  const ticks = Array.from({ length: count }, (_, i) => Number((start + (step * i)).toFixed(2)))
  if (start < 0 && end > 0 && !ticks.some((v) => Math.abs(v) < 0.01)) {
    ticks.push(0)
  }
  return [...new Set(ticks)].sort((a, b) => a - b)
}

function formatDistanceTick(value) {
  if (value < 0) return ''
  return num(value, 1)
}

const INSULIN_AXIS_MAX = 10

function BolusBarShape(props) {
  const {
    x,
    y,
    width,
    height,
    fill,
    payload,
    activeDistance,
  } = props

  const bolus = payload?.bolus
  const overLimit = bolus != null && Number(bolus) > INSULIN_AXIS_MAX
  const centerX = x + width / 2
  const baseY = y + height
  const isActive =
    activeDistance != null
    && payload?.distance_km != null
    && Math.abs(Number(payload.distance_km) - Number(activeDistance)) < 0.0001

  if (overLimit) {
    return (
      <g>
        <line x1={centerX} y1={baseY} x2={centerX} y2={y} stroke={fill} strokeWidth={3} />
        <circle cx={centerX} cy={y} r={4} fill={fill} />
        {isActive ? (
          <text x={centerX + 5} y={Math.max(12, y - 8)} fill={fill} fontSize={10} fontWeight={700}>
            {`${num(bolus, 1)}U`}
          </text>
        ) : null}
      </g>
    )
  }

  return <rect x={x} y={y} width={width} height={height} fill={fill} />
}

function hrColor(hr, hrBasis = null) {
  if (hr == null || Number.isNaN(Number(hr))) return '#5f7a96'
  const h = Number(hr)
  const th = hrBasis?.thresholds_bpm
  if (th) {
    if (h < th.light_max) return '#2f6fb0'
    if (h < th.vigorous_min) return '#1f8a5b'
    if (h < th.ihe_burst_min) return '#d16a00'
    return '#be2f2f'
  }
  if (h < 106) return '#2f6fb0'
  if (h < 129) return '#1f8a5b'
  if (h < 149) return '#d16a00'
  return '#be2f2f'
}

function bgColor(bg) {
  if (bg == null || Number.isNaN(Number(bg))) return '#8b97a7'
  const g = Number(bg)
  if (g <= 3.9 || g >= 12.9) return '#be2f2f'
  if (g >= 4.0 && g <= 8.0) return '#1f8a5b'
  return '#d16a00'
}

function RouteMap({ track, hourMarkers, allowBgToggle = true, initialMode = 'hr', modeKey = 'default', hrBasis = null }) {
  const [mapColorMode, setMapColorMode] = useState(initialMode === 'bg' ? 'bg' : 'hr')
  const effectiveMode = allowBgToggle ? mapColorMode : 'hr'

  const cleanTrack = useMemo(
    () => (track || [])
      .filter((p) => Array.isArray(p) && p.length >= 2 && p[0] != null && p[1] != null)
      .map((p) => ({
        lat: Number(p[0]),
        lon: Number(p[1]),
        hr: p[2] == null ? null : Number(p[2]),
        bg: p[3] == null ? null : Number(p[3]),
      })),
    [track],
  )

  const hasBgData = useMemo(
    () => cleanTrack.some((p) => p.bg != null && !Number.isNaN(p.bg)),
    [cleanTrack],
  )

  const sampledTrack = useMemo(() => {
    const maxPoints = 1200
    if (cleanTrack.length <= maxPoints) return cleanTrack
    const step = Math.ceil(cleanTrack.length / maxPoints)
    return cleanTrack.filter((_, idx) => idx % step === 0)
  }, [cleanTrack])

  const latLngs = useMemo(
    () => sampledTrack.map((p) => [p.lat, p.lon]),
    [sampledTrack],
  )

  const segments = useMemo(
    () => sampledTrack.slice(1).map((pt, idx) => ({
      coords: [
        [sampledTrack[idx].lat, sampledTrack[idx].lon],
        [pt.lat, pt.lon],
      ],
      hr: pt.hr,
      bg: pt.bg,
    })),
    [sampledTrack],
  )

  const hourMarkerRows = useMemo(
    () => (Array.isArray(hourMarkers) ? hourMarkers : [])
      .filter((m) => m?.lat != null && m?.lon != null)
      .map((m) => ({ lat: Number(m.lat), lon: Number(m.lon), label: m.label || '' })),
    [hourMarkers],
  )

  if (!sampledTrack.length) {
    return <p className="empty">No GPS track available for this walk.</p>
  }

  const start = sampledTrack[0]
  const end = sampledTrack[sampledTrack.length - 1]

  return (
    <div className="route-map-shell">
      {allowBgToggle ? (
        <div className="route-map-controls" style={{ display: 'flex', gap: '0.75rem', flexWrap: 'wrap', marginBottom: '0.5rem' }}>
          <>
            <label style={{ display: 'inline-flex', alignItems: 'center', gap: '0.35rem' }}>
              <input
                type="radio"
                name={`map-color-mode-${modeKey}`}
                value="hr"
                checked={mapColorMode === 'hr'}
                onChange={() => setMapColorMode('hr')}
              />
              HR colouring
            </label>
            <label style={{ display: 'inline-flex', alignItems: 'center', gap: '0.35rem' }}>
              <input
                type="radio"
                name={`map-color-mode-${modeKey}`}
                value="bg"
                checked={mapColorMode === 'bg'}
                onChange={() => setMapColorMode('bg')}
              />
              BG colouring
            </label>
          </>
        </div>
      ) : null}
      <MapContainer
        className="route-map"
        bounds={latLngs}
        boundsOptions={{ padding: [20, 20] }}
        scrollWheelZoom
      >
        <TileLayer
          attribution="&copy; OpenStreetMap contributors"
          url="https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png"
        />
        {segments.map((seg, idx) => (
          <Polyline
            key={`seg-${idx}`}
            positions={seg.coords}
            pathOptions={{
              color: effectiveMode === 'bg' ? bgColor(seg.bg) : hrColor(seg.hr, hrBasis),
              weight: 4,
              opacity: 0.9,
              dashArray: effectiveMode === 'bg' && seg.bg == null ? '6 6' : undefined,
            }}
          />
        ))}
        {hourMarkerRows.map((m, idx) => (
          <CircleMarker key={`hour-${idx}`} center={[m.lat, m.lon]} radius={4} pathOptions={{ color: '#2b4b73', weight: 2, fillColor: '#2b4b73', fillOpacity: 0.9 }}>
            <LeafletTooltip direction="top" permanent offset={[0, -6]} className="route-hour-badge">{m.label || `${idx + 1}h`}</LeafletTooltip>
          </CircleMarker>
        ))}
        <CircleMarker center={[start.lat, start.lon]} radius={6} pathOptions={{ color: '#ffffff', weight: 2, fillColor: '#1f8a5b', fillOpacity: 1 }}>
          <LeafletTooltip direction="top" offset={[0, -6]}>Start</LeafletTooltip>
        </CircleMarker>
        <CircleMarker center={[end.lat, end.lon]} radius={6} pathOptions={{ color: '#ffffff', weight: 2, fillColor: '#be2f2f', fillOpacity: 1 }}>
          <LeafletTooltip direction="top" offset={[0, -6]}>Finish</LeafletTooltip>
        </CircleMarker>
      </MapContainer>
      <div className="route-legend">
        {effectiveMode === 'hr' ? (
          <>
            <span><i style={{ background: '#2f6fb0' }} />Light (&lt;40% HRR)</span>
            <span><i style={{ background: '#1f8a5b' }} />Moderate (40–59% HRR)</span>
            <span><i style={{ background: '#d16a00' }} />Vigorous (≥60% HRR)</span>
            <span><i style={{ background: '#be2f2f' }} />Peak / IHE (≥85% HRmax)</span>
          </>
        ) : (
          <>
            <span><i style={{ background: '#1f8a5b' }} />In range BG</span>
            <span><i style={{ background: '#d16a00' }} />Mild deviation</span>
            <span><i style={{ background: '#be2f2f' }} />Hypo/Hyper risk</span>
            {!hasBgData ? <span><i style={{ background: '#8b97a7' }} />No BGM data trace</span> : null}
          </>
        )}
      </div>
    </div>
  )
}

const DISTANCE_CHART_MARGIN = { top: 8, right: 8, left: 8, bottom: 8 }
const DISTANCE_LEFT_Y_WIDTH = 62
const DISTANCE_RIGHT_Y_WIDTH = 64
const EFFORT_HR_REFERENCE_DEFAULT = 120
const EFFORT_HR_REFERENCE_MIN = 90
const EFFORT_HR_REFERENCE_MAX = 150
const EFFORT_SCALE_MIN_DEFAULT = 0.6
const EFFORT_SCALE_MIN_MIN = 0.3
const EFFORT_SCALE_MIN_MAX = 1.0
const EFFORT_SCALE_MAX_DEFAULT = 1.8
const EFFORT_SCALE_MAX_MIN = 1.1
const EFFORT_SCALE_MAX_MAX = 2.5
const ANALYTICS_PREFS_KEY = 'walkies.analyticsPrefs.v1'
const INSULIN_MODEL_NORMAL = 'normal'
const INSULIN_MODEL_SMARTGUARD = 'smartguard'

function clamp(value, min, max) {
  return Math.max(min, Math.min(max, value))
}

function loadAnalyticsPrefs() {
  if (typeof window === 'undefined') {
    return {
      effortHrReference: EFFORT_HR_REFERENCE_DEFAULT,
      effortScaleMin: EFFORT_SCALE_MIN_DEFAULT,
      effortScaleMax: EFFORT_SCALE_MAX_DEFAULT,
      insulinModelMode: INSULIN_MODEL_NORMAL,
    }
  }

  try {
    const raw = window.localStorage.getItem(ANALYTICS_PREFS_KEY)
    const parsed = raw ? JSON.parse(raw) : {}
    const effortScaleMin = clamp(Number(parsed.effortScaleMin) || EFFORT_SCALE_MIN_DEFAULT, EFFORT_SCALE_MIN_MIN, EFFORT_SCALE_MIN_MAX)
    const effortScaleMax = clamp(Number(parsed.effortScaleMax) || EFFORT_SCALE_MAX_DEFAULT, EFFORT_SCALE_MAX_MIN, EFFORT_SCALE_MAX_MAX)
    return {
      effortHrReference: clamp(Number(parsed.effortHrReference) || EFFORT_HR_REFERENCE_DEFAULT, EFFORT_HR_REFERENCE_MIN, EFFORT_HR_REFERENCE_MAX),
      effortScaleMin: Math.min(effortScaleMin, effortScaleMax - 0.1),
      effortScaleMax: Math.max(effortScaleMax, effortScaleMin + 0.1),
      insulinModelMode: parsed.insulinModelMode === INSULIN_MODEL_SMARTGUARD ? INSULIN_MODEL_SMARTGUARD : INSULIN_MODEL_NORMAL,
    }
  } catch {
    return {
      effortHrReference: EFFORT_HR_REFERENCE_DEFAULT,
      effortScaleMin: EFFORT_SCALE_MIN_DEFAULT,
      effortScaleMax: EFFORT_SCALE_MAX_DEFAULT,
      insulinModelMode: INSULIN_MODEL_NORMAL,
    }
  }
}

export default function WalkAnalysisView({
  walkId,
  insulinProfile,
  apiFetch,
  shareToken,
  onRenamed,
  onBack,
  backLabel = 'Back to Activities',
}) {
  const chartTheme = useChartTheme()
  const toast = useToast()
  const initialPrefs = useMemo(() => loadAnalyticsPrefs(), [])
  const [data, setData] = useState(null)
  const [error, setError] = useState(null)
  const [loading, setLoading] = useState(false)
  const [activeDistance, setActiveDistance] = useState(null)
  const [effortHrReference, setEffortHrReference] = useState(initialPrefs.effortHrReference)
  const [effortScaleMin, setEffortScaleMin] = useState(initialPrefs.effortScaleMin)
  const [effortScaleMax, setEffortScaleMax] = useState(initialPrefs.effortScaleMax)
  const [analysisTab, setAnalysisTab] = useState('general')
  const [insulinModelMode, setInsulinModelMode] = useState(initialPrefs.insulinModelMode)
  const [showInsulinModelModal, setShowInsulinModelModal] = useState(false)
  const [isEditingName, setIsEditingName] = useState(false)
  const [editedName, setEditedName] = useState('')
  const [rating, setRating] = useState(3)
  const [updatingModality, setUpdatingModality] = useState(false)
  const [reloadNonce, setReloadNonce] = useState(0)

  useEffect(() => {
    if (!walkId && !shareToken) return
    setLoading(true)
    setError(null)

    const fetchPromise = shareToken
      ? fetch(`/api/share/${encodeURIComponent(shareToken)}/analysis-data`)
      : apiFetch(`/api/activities/${encodeURIComponent(walkId)}/analysis-data`)

    fetchPromise
      .then(async (res) => {
        if (!res.ok) {
          const payload = await res.json().catch(() => ({}))
          throw new Error(payload.detail || 'Failed to load activity analysis')
        }
        return res.json()
      })
      .then(setData)
      .catch((err) => setError(err.message || 'Failed to load activity analysis'))
      .finally(() => setLoading(false))
  }, [walkId, shareToken, apiFetch, reloadNonce])

  useEffect(() => {
    if (typeof window === 'undefined') return
    window.localStorage.setItem(ANALYTICS_PREFS_KEY, JSON.stringify({
      effortHrReference,
      effortScaleMin,
      effortScaleMax,
      insulinModelMode,
    }))
  }, [effortHrReference, effortScaleMin, effortScaleMax, insulinModelMode])

  const metrics = data?.metrics || {}
  const userSettings = data?.user_settings || {}
  const glucoseUnit = userSettings.glucose_unit === 'mg/dL' ? 'mg/dL' : 'mmol/L'
  const bgDecimals = glucoseUnit === 'mg/dL' ? 0 : 1
  const bgSlopeDecimals = glucoseUnit === 'mg/dL' ? 0 : 2
  const userType = userSettings.user_type || (
    userSettings.insulin_type === 'ClosedLoopPump' ? 'diabetic_closed_loop'
      : userSettings.insulin_type === 'Pump' ? 'diabetic_pump'
        : userSettings.insulin_type === 'MDI' ? 'diabetic_mdi'
          : userSettings.insulin_type === 'OralOrLifestyle' ? 'diabetic_lifestyle'
            : 'non_diabetic'
  )

  const hasCGM = ['diabetic_closed_loop', 'diabetic_pump', 'diabetic_mdi', 'diabetic_lifestyle', 'non_diabetic_cgm'].includes(userType)
  const hasInsulin = ['diabetic_closed_loop', 'diabetic_pump', 'diabetic_mdi'].includes(userType)
  const hasPump = ['diabetic_closed_loop', 'diabetic_pump'].includes(userType)
  const hasClosedLoop = userType === 'diabetic_closed_loop' || userSettings.insulin_type === 'ClosedLoopPump'

  useEffect(() => {
    if (!hasCGM && analysisTab !== 'general') {
      setAnalysisTab('general')
    }
  }, [hasCGM, analysisTab])

  useEffect(() => {
    if (data?.name != null) {
      setEditedName(data.name)
    } else if (data?.date != null) {
      setEditedName(data.date)
    }
  }, [data])

  const handleRenameSubmit = async (e) => {
    e.preventDefault()
    if (!walkId || !apiFetch) return
    try {
      const res = await apiFetch(`/api/walks/${encodeURIComponent(walkId)}/rename`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name: editedName })
      })
      if (!res.ok) {
        const payload = await res.json().catch(() => ({}))
        throw new Error(payload.detail || 'Failed to rename walk')
      }
      const resData = await res.json()
      setData(prev => prev ? { ...prev, name: resData.name } : prev)
      setIsEditingName(false)
      toast.success('Activity renamed', resData.name)
      if (onRenamed) onRenamed()
    } catch (err) {
      toast.error('Rename failed', err.message || 'Failed to rename activity')
    }
  }

  useEffect(() => {
    if (data?.rating != null) {
      setRating(data.rating)
    }
  }, [data])

  const handleRatingChange = async (newRating) => {
    if (!walkId || !apiFetch || shareToken) return
    try {
      const res = await apiFetch(`/api/walks/${encodeURIComponent(walkId)}/rate`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ rating: newRating })
      })
      if (!res.ok) {
        const payload = await res.json().catch(() => ({}))
        throw new Error(payload.detail || 'Failed to update rating')
      }
      setRating(newRating)
      setData(prev => prev ? { ...prev, rating: newRating } : prev)
      if (onRenamed) onRenamed()
    } catch (err) {
      toast.error('Rating update failed', err.message || 'Failed to update rating')
    }
  }

  const handleModalityChange = async (nextModality) => {
    if (!walkId || !apiFetch || shareToken) return
    setUpdatingModality(true)
    try {
      const res = await apiFetch(`/api/activities/${encodeURIComponent(walkId)}/modality`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ modality: nextModality }),
      })
      if (!res.ok) {
        const errPayload = await res.json().catch(() => ({}))
        throw new Error(errPayload.detail || 'Failed to update modality')
      }
      setReloadNonce((n) => n + 1)
      toast.success('Modality updated', nextModality === 'auto' ? 'Reverted to auto-detected modality.' : `Reclassified as ${getModalityMeta(nextModality).label}.`)
      if (onRenamed) onRenamed()
    } catch (err) {
      toast.error('Modality update failed', err.message || 'Failed to update modality')
    } finally {
      setUpdatingModality(false)
    }
  }

  const payload = useMemo(() => data?.payload || {}, [data])
  const sportType = payload.sport_type || data?.sport_type || 'walking'
  const modality = payload.modality || data?.modality || 'aerobic'
  const modalitySource = payload.modality_source || data?.modality_source || 'auto'
  const isIndoor = Boolean(payload.is_indoor ?? data?.is_indoor)
  const isTimeAxis = payload.xAxisMode === 'time'
  const activityFoodEntries = useMemo(() => data?.food_entries || [], [data])
  const activityFoodMarkers = useMemo(() => {
    const key = isTimeAxis ? 'elapsed_min' : 'distance_km'
    return activityFoodEntries
      .filter((entry) => entry.timing === 'during' && entry[key] != null)
      .map((entry) => ({
        id: entry.id,
        x: Number(entry[key]),
        label: entry.carbs_g != null ? `${Math.round(entry.carbs_g)}g` : entry.description.slice(0, 10),
        entry,
      }))
  }, [activityFoodEntries, isTimeAxis])
  const activityFoodStats = useMemo(() => {
    const durationMin = Number(data?.metrics?.duration_min || data?.payload?.duration_min || 0)
    let totalCarbs = 0
    let duringCarbs = 0
    for (const item of activityFoodEntries) {
      if (item.carbs_g != null) {
        const c = Number(item.carbs_g)
        totalCarbs += c
        if (item.timing === 'during') duringCarbs += c
      }
    }
    const carbsPerHr = durationMin >= 10 && duringCarbs > 0 ? Math.round((duringCarbs / (durationMin / 60)) * 10) / 10 : null
    return { totalCarbs: Math.round(totalCarbs * 10) / 10, duringCarbs: Math.round(duringCarbs * 10) / 10, carbsPerHr }
  }, [activityFoodEntries, data])
  const xKey = isTimeAxis ? 'elapsed_min' : 'distance_km'
  const xUnit = isTimeAxis ? ' min' : ' km'
  const formatXTick = useCallback(
    (v) => (isTimeAxis ? `${Math.round(Number(v))}` : formatDistanceTick(v)),
    [isTimeAxis],
  )
  const formatXLabel = useCallback(
    (v) => (isTimeAxis ? `${num(v, 1)} min` : `${num(v, 2)} km`),
    [isTimeAxis],
  )

  const hrBasis = payload.hrBasis || null
  const hrAvailable = payload.hrAvailable !== false
  const telemetrySummary = payload.telemetrySummary || {}
  const pairedSessions = payload.pairedSessions || []
  const stressSummary = data?.payload?.stressAnalytics?.summary || {}
  const insulinStressSummary = data?.payload?.insulinStressEffect?.summary || {}
  const smartguardSummary = data?.payload?.smartguard?.summary || {}
  const trendRows = useMemo(() => (data?.payload?.stressTrend || []).slice(-8), [data])

  const activityRows = useMemo(
    () => (payload.activity || []).filter((r) => r[xKey] != null),
    [payload.activity, xKey],
  )
  const glucoseRows = useMemo(
    () => (payload.bg || []).filter((r) => r[xKey] != null),
    [payload.bg, xKey],
  )
  const basalRows = useMemo(
    () => (payload.basal || []).filter((r) => r[xKey] != null),
    [payload.basal, xKey],
  )
  const bolusRows = useMemo(
    () => (payload.bolus || []).filter((r) => r[xKey] != null),
    [payload.bolus, xKey],
  )
  const weatherRows = useMemo(
    () => (payload.weather || []).filter((r) => r.distance_km != null),
    [payload.weather],
  )
  const windRows = useMemo(
    () => (payload.windProfile || []).filter((r) => r.distance_km != null),
    [payload.windProfile],
  )
  const stressRows = useMemo(
    () => (payload.stressAnalytics?.series || []).filter((r) => r[xKey] != null),
    [payload.stressAnalytics, xKey],
  )
  const smartguardRows = useMemo(
    () => (payload.smartguard?.events || []).filter((r) => r[xKey] != null),
    [payload.smartguard, xKey],
  )
  const smartguardMarkerRows = useMemo(
    () => smartguardRows.filter((r) => r[xKey] != null),
    [smartguardRows, xKey],
  )
  const predictedLowMarkerCount = useMemo(
    () => smartguardMarkerRows.filter((r) => r.state === 'predicted_low_suspend').length,
    [smartguardMarkerRows],
  )
  const mapTrack = payload.mapTrack || []
  const mapHourMarkers = payload.mapHourMarkers || []
  const showGpsMap = !isIndoor && mapTrack.length > 0

  const glucoseChartRows = useMemo(() => {
    const byX = new Map()
    activityRows.forEach((row) => {
      const k = row[xKey]
      if (k == null) return
      byX.set(k, {
        [xKey]: k,
        distance_km: row.distance_km ?? null,
        elapsed_min: row.elapsed_min ?? null,
        timestamp: row.timestamp_iso || null,
        hr: row.hr ?? null,
        bg: null,
        basal: null,
        bolus: null,
      })
    })
    glucoseRows.forEach((row) => {
      const k = row[xKey]
      if (k == null) return
      const existing = byX.get(k) || {
        [xKey]: k,
        distance_km: row.distance_km ?? null,
        elapsed_min: row.elapsed_min ?? null,
        timestamp: row.timestamp || null,
        hr: null,
        bg: null,
        basal: null,
        bolus: null,
      }
      if (!existing.timestamp && row.timestamp) existing.timestamp = row.timestamp
      existing.bg = row.bg
      byX.set(k, existing)
    })
    basalRows.forEach((row) => {
      const k = row[xKey]
      if (k == null) return
      const existing = byX.get(k) || {
        [xKey]: k,
        distance_km: row.distance_km ?? null,
        elapsed_min: row.elapsed_min ?? null,
        timestamp: row.timestamp || null,
        hr: null,
        bg: null,
        basal: null,
        bolus: null,
      }
      if (!existing.timestamp && row.timestamp) existing.timestamp = row.timestamp
      existing.basal = row.rate
      byX.set(k, existing)
    })
    bolusRows.forEach((row) => {
      const k = row[xKey]
      if (k == null) return
      const existing = byX.get(k) || {
        [xKey]: k,
        distance_km: row.distance_km ?? null,
        elapsed_min: row.elapsed_min ?? null,
        timestamp: row.timestamp || null,
        hr: null,
        bg: null,
        basal: null,
        bolus: null,
      }
      if (!existing.timestamp && row.timestamp) existing.timestamp = row.timestamp
      existing.bolus = row.units
      byX.set(k, existing)
    })
    return Array.from(byX.values())
      .map((row) => ({
        ...row,
        bg: row.bg != null ? mmolToDisplay(row.bg, glucoseUnit, bgDecimals) : null,
        bolus_display: row.bolus == null ? null : Math.min(Number(row.bolus), INSULIN_AXIS_MAX),
      }))
      .sort((a, b) => a[xKey] - b[xKey])
  }, [activityRows, glucoseRows, basalRows, bolusRows, glucoseUnit, bgDecimals, xKey])

  const elevationHrBgChartRows = useMemo(() => {
    const byX = new Map()

    activityRows.forEach((row) => {
      const k = row[xKey]
      if (k == null) return
      byX.set(k, {
        [xKey]: k,
        distance_km: row.distance_km ?? null,
        elapsed_min: row.elapsed_min ?? null,
        altitude_m: row.altitude_m ?? null,
        power_w: row.power_w ?? null,
        hr: row.hr ?? null,
        bg: null,
      })
    })

    glucoseRows.forEach((row) => {
      const k = row[xKey]
      if (k == null) return
      const existing = byX.get(k) || {
        [xKey]: k,
        distance_km: row.distance_km ?? null,
        elapsed_min: row.elapsed_min ?? null,
        altitude_m: null,
        power_w: null,
        hr: null,
        bg: null,
      }
      existing.bg = row.bg != null ? mmolToDisplay(row.bg, glucoseUnit, bgDecimals) : null
      byX.set(k, existing)
    })

    return Array.from(byX.values()).sort((a, b) => a[xKey] - b[xKey])
  }, [activityRows, glucoseRows, glucoseUnit, bgDecimals, xKey])

  const glucoseInsulinChartRows = useMemo(() => {
    if (!glucoseChartRows.length) return []

    // Build IOB function from insulin profile
    const iob = insulinProfile ? buildIobFn(insulinProfile) : null
    if (!iob) return glucoseChartRows.map((row) => ({ ...row, bolus_decay: null }))

    const durationSecs = ((insulinProfile.durationMinHours + insulinProfile.durationMaxHours) / 2) * 3600

    const bolusEvents = bolusRows
      .map((row) => ({

        ts: Date.parse(row.timestamp || ''),
        units: Number(row.units),
      }))
      .filter((row) => Number.isFinite(row.ts) && Number.isFinite(row.units) && row.units > 0)
      .sort((a, b) => a.ts - b.ts)

    if (!bolusEvents.length) {
      return glucoseChartRows.map((row) => ({ ...row, bolus_decay: null }))
    }

    const smartguardEvents = smartguardRows
      .map((row) => ({ ts: Date.parse(row.timestamp || ''), state: row.state || 'other' }))
      .filter((row) => Number.isFinite(row.ts))
      .sort((a, b) => a.ts - b.ts)

    const effortScale = (hrValue) => {
      if (!Number.isFinite(hrValue)) return 1
      const scaled = hrValue / effortHrReference
      return Math.max(effortScaleMin, Math.min(effortScaleMax, scaled))
    }

    const effortSamples = activityRows
      .map((row) => ({
        ts: Date.parse(row.timestamp_iso || ''),
        hr: Number(row.hr),
      }))
      .filter((row) => Number.isFinite(row.ts))
      .sort((a, b) => a.ts - b.ts)

    const cumulativeEffortSeconds = []
    if (effortSamples.length > 0) {
      cumulativeEffortSeconds.push(0)
      for (let i = 1; i < effortSamples.length; i += 1) {
        const dtSecs = Math.max(0, (effortSamples[i].ts - effortSamples[i - 1].ts) / 1000)
        const scaleAvg = (effortScale(effortSamples[i - 1].hr) + effortScale(effortSamples[i].hr)) / 2
        cumulativeEffortSeconds.push(cumulativeEffortSeconds[i - 1] + dtSecs * scaleAvg)
      }
    }

    const effortSecondsAt = (ts) => {
      if (!Number.isFinite(ts) || effortSamples.length === 0) return null
      if (effortSamples.length === 1) {
        return ((ts - effortSamples[0].ts) / 1000) * effortScale(effortSamples[0].hr)
      }

      if (ts <= effortSamples[0].ts) {
        return ((ts - effortSamples[0].ts) / 1000) * effortScale(effortSamples[0].hr)
      }

      const lastIdx = effortSamples.length - 1
      if (ts >= effortSamples[lastIdx].ts) {
        return cumulativeEffortSeconds[lastIdx]
          + ((ts - effortSamples[lastIdx].ts) / 1000) * effortScale(effortSamples[lastIdx].hr)
      }

      let lo = 0
      let hi = lastIdx
      while (lo < hi - 1) {
        const mid = (lo + hi) >> 1
        if (effortSamples[mid].ts <= ts) lo = mid
        else hi = mid
      }

      const segStartTs = effortSamples[lo].ts
      const segDt = Math.max(1, (effortSamples[hi].ts - segStartTs) / 1000)
      const frac = Math.max(0, Math.min(1, (ts - segStartTs) / 1000 / segDt))
      const segScale = (effortScale(effortSamples[lo].hr) + effortScale(effortSamples[hi].hr)) / 2
      return cumulativeEffortSeconds[lo] + (segDt * frac * segScale)
    }

    const smartguardFactorAt = (ts) => {
      if (insulinModelMode !== INSULIN_MODEL_SMARTGUARD || smartguardEvents.length === 0 || !Number.isFinite(ts)) {
        return 1.0
      }

      let latestState = null
      for (let i = 0; i < smartguardEvents.length; i += 1) {
        if (smartguardEvents[i].ts > ts) break
        latestState = smartguardEvents[i].state
      }

      if (latestState === 'predicted_low_suspend') return 0.20
      if (latestState === 'suspend') return 0.35
      if (latestState === 'resume') return 1.0
      return 1.0
    }

    return glucoseChartRows.map((row) => {
      const rowTs = Date.parse(row.timestamp || '')
      if (!Number.isFinite(rowTs)) return { ...row, bolus_decay: null }

      const rowEffortSecs = effortSecondsAt(rowTs)
      if (rowEffortSecs == null) return { ...row, bolus_decay: null }

      let activeUnits = 0
      for (const event of bolusEvents) {
        const eventEffortSecs = effortSecondsAt(event.ts)
        if (eventEffortSecs == null) continue
        const dtEffortSecs = rowEffortSecs - eventEffortSecs
        if (dtEffortSecs < 0 || dtEffortSecs > durationSecs) continue
        activeUnits += event.units * iob(dtEffortSecs)
      }

      activeUnits *= smartguardFactorAt(rowTs)

      return {
        ...row,
        bolus_decay: activeUnits > 0.01 ? Math.min(activeUnits, INSULIN_AXIS_MAX) : null,
      }
    })
  }, [glucoseChartRows, bolusRows, insulinProfile, activityRows, effortHrReference, effortScaleMin, effortScaleMax, smartguardRows, insulinModelMode])

  const weatherChartRows = useMemo(() => {
    const byDistance = new Map()
    weatherRows.forEach((row) => {
      byDistance.set(row.distance_km, {
        distance_km: row.distance_km,
        temp_c: row.temp_c,
        apparent_c: row.apparent_c,
        wind_kph: row.wind_kph,
        headwind_kph: null,
      })
    })
    windRows.forEach((row) => {
      const key = row.distance_km
      const existing = byDistance.get(key) || {
        distance_km: key,
        temp_c: null,
        apparent_c: null,
        wind_kph: null,
        headwind_kph: null,
      }
      existing.headwind_kph = row.headwind_kph
      byDistance.set(key, existing)
    })
    return Array.from(byDistance.values()).sort((a, b) => a.distance_km - b.distance_km)
  }, [weatherRows, windRows])

  const weatherChartRowsSmoothed = useMemo(
    () => bucketSeries(weatherChartRows, 120),
    [weatherChartRows],
  )

  const distanceDomain = useMemo(() => {
    if (isTimeAxis) {
      if (payload.chartTimeStart != null && payload.chartTimeEnd != null) {
        return [payload.chartTimeStart, payload.chartTimeEnd]
      }
      return buildDistanceDomain([
        ...activityRows.map((row) => row.elapsed_min),
        ...glucoseChartRows.map((row) => row.elapsed_min),
        ...stressRows.map((row) => row.elapsed_min),
      ])
    }
    if (payload.chartDistanceStart != null && payload.chartDistanceEnd != null) {
      return [payload.chartDistanceStart, payload.chartDistanceEnd]
    }

    return buildDistanceDomain([
      ...activityRows.map((row) => row.distance_km),
      ...glucoseChartRows.map((row) => row.distance_km),
      ...weatherChartRows.map((row) => row.distance_km),
      ...stressRows.map((row) => row.distance_km),
    ])
  }, [isTimeAxis, payload.chartTimeStart, payload.chartTimeEnd, payload.chartDistanceStart, payload.chartDistanceEnd, activityRows, glucoseChartRows, weatherChartRows, stressRows])

  const distanceTicks = useMemo(() => buildDistanceTicks(distanceDomain), [distanceDomain])

  const trendChartRows = useMemo(
    () => trendRows.map((row, index) => ({ ...row, x_index: index })),
    [trendRows],
  )

  const trendDomain = useMemo(() => {
    if (!trendChartRows.length) return [0, 1]
    const min = trendChartRows[0].x_index
    const max = trendChartRows[trendChartRows.length - 1].x_index
    const span = Math.max(max - min, 1)
    const buffer = span * 0.05
    return [min - buffer, max + buffer]
  }, [trendChartRows])

  const trendTicks = useMemo(() => trendChartRows.map((row) => row.x_index), [trendChartRows])

  const trendTickLabelByIndex = useMemo(
    () => new Map(trendChartRows.map((row) => [row.x_index, row.date || 'n/a'])),
    [trendChartRows],
  )

  const phaseRows = useMemo(
    () => (payload?.phaseAnalytics?.phases || []).map((p) => ({
      ...p,
      slope_display: p.slope_per_hour != null ? mmolDeltaToDisplay(p.slope_per_hour, glucoseUnit, bgSlopeDecimals) : null,
    })),
    [payload?.phaseAnalytics, glucoseUnit, bgSlopeDecimals],
  )
  const intensityRows = useMemo(
    () => (payload?.intensityAnalytics || []).map((r) => ({
      ...r,
      bg_std_display: r.bg_std != null ? mmolDeltaToDisplay(r.bg_std, glucoseUnit, bgSlopeDecimals) : null,
      bg_slope_display: r.bg_slope_per_hour != null ? mmolDeltaToDisplay(r.bg_slope_per_hour, glucoseUnit, bgSlopeDecimals) : null,
    })),
    [payload?.intensityAnalytics, glucoseUnit, bgSlopeDecimals],
  )
  const riskProfile = useMemo(() => payload?.riskProfile || null, [payload])
  const recoveryPhases = useMemo(() => payload?.recoveryPhases || [], [payload])
  const sensorGaps = useMemo(() => payload?.sensorGaps || [], [payload])
  const hasBgInsights = glucoseRows.length > 0

  const insightLines = useMemo(() => {
    const lines = []

    if (metrics.weather_stress_band) {
      lines.push(`Weather stress is ${metrics.weather_stress_band.toLowerCase()} (${fmt(metrics.weather_stress_score, 0)}).`)
    }

    if (stressSummary.band) {
      lines.push(`Cardiac decoupling signal is ${String(stressSummary.band).toLowerCase()} (${fmt(stressSummary.score, 0)}).`)
    }

    if (hasBgInsights) {
      const during = phaseRows.find((p) => p.key === 'during')
      if (during?.slope_per_hour != null) {
        const trend = Number(during.slope_per_hour) < -0.2 ? 'falling' : Number(during.slope_per_hour) > 0.2 ? 'rising' : 'stable'
        lines.push(`During-walk glucose trend is ${trend} (${formatGlucoseSlope(during.slope_per_hour, glucoseUnit)}).`)
      }

      const topZone = [...intensityRows]
        .filter((row) => row?.minutes != null)
        .sort((a, b) => Number(b.minutes) - Number(a.minutes))[0]
      if (topZone?.zone) {
        lines.push(`Most time was spent in HR zone ${topZone.zone} (${fmt(topZone.minutes, 0, ' min')}).`)
      }
    }

    return lines
  }, [metrics.weather_stress_band, metrics.weather_stress_score, stressSummary.band, stressSummary.score, hasBgInsights, phaseRows, intensityRows, glucoseUnit])

  if (loading) {
    return (
      <section className="card">
        <p className="empty">Loading analysis...</p>
      </section>
    )
  }

  if (error) {
    return (
      <section className="card">
        <p className="msg-error" style={{ padding: '1rem' }}>{error}</p>
      </section>
    )
  }

  if (!data) {
    return null
  }

  const walkTitle = data.name || data.date || walkId
  const sportMeta = getSportMeta(sportType)
  const modalityMeta = getModalityMeta(modality)

  const distStr = metrics.distance_km != null && Number(metrics.distance_km) > 0.05 ? `${fmt(metrics.distance_km, 2)} km` : null
  const durStr = metrics.duration_h != null ? `${fmt(metrics.duration_h, 1)} h` : null
  const subtitleParts = [data.date, distStr, durStr, isIndoor ? 'Indoor / Non-GPS' : null].filter(Boolean)

  return (
    <section className="analysis-view">
      <section className="card analysis-header-card">
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.75rem', flexWrap: 'wrap', marginBottom: '0.65rem' }}>
          {onBack && !shareToken ? (
            <button type="button" className="btn-back" onClick={onBack}>
              <ArrowLeft size={15} />
              <span>{backLabel}</span>
            </button>
          ) : <div />}

          {!shareToken && (
            <SharePopover apiFetch={apiFetch} shareType="walk" walkId={walkId} label="Share" />
          )}
        </div>

        {isEditingName ? (
          <form onSubmit={handleRenameSubmit} style={{ display: 'flex', gap: '0.5rem', alignItems: 'center', marginBottom: '0.5rem', flexWrap: 'wrap' }}>
            <input
              type="text"
              className="ui-input"
              value={editedName}
              onChange={(e) => setEditedName(e.target.value)}
              style={{
                fontSize: '1.15rem',
                fontWeight: 700,
                flex: '1 1 240px',
                maxWidth: '420px',
              }}
              placeholder="Activity name"
              autoFocus
            />
            <button className="btn-primary" type="submit" style={{ padding: '0.4rem 0.9rem', fontSize: '0.84rem' }}>Save</button>
            <button
              className="btn-secondary"
              type="button"
              onClick={() => {
                setIsEditingName(false)
                setEditedName(data.name || data.date || '')
              }}
            >
              Cancel
            </button>
          </form>
        ) : (
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem', marginBottom: '0.35rem', flexWrap: 'wrap' }}>
            <span className="sport-icon-badge" style={{ width: 34, height: 34 }}>
              <SportIcon sportType={sportType} size={17} />
            </span>
            <h2 style={{ fontSize: '1.35rem', fontWeight: 800, letterSpacing: '-0.02em', textTransform: 'none', color: 'var(--text)', margin: 0 }}>
              {walkTitle}
            </h2>
            {!shareToken && (
              <button
                type="button"
                className="btn-icon"
                style={{ width: 28, height: 28, padding: 0 }}
                onClick={() => setIsEditingName(true)}
                title="Rename activity"
                aria-label="Rename activity"
              >
                <Pencil size={13} />
              </button>
            )}
          </div>
        )}

        <p className="analysis-subtitle mono-num">{subtitleParts.join(' · ')}</p>

        <div style={{ display: 'flex', alignItems: 'center', gap: '0.45rem', flexWrap: 'wrap', marginTop: '0.55rem' }}>
          <span className="badge-pill">
            <SportIcon sportType={sportType} size={13} />
            <span>{sportMeta.label}</span>
          </span>

          {!shareToken ? (
            <label
              className={`badge-pill ${modalityMeta.badgeClass}`}
              style={{ cursor: 'pointer' }}
              title="Click to override physiological modality classification"
            >
              <span>Modality:</span>
              <select
                aria-label="Override activity modality"
                value={payload.modality_override || modality}
                disabled={updatingModality}
                onChange={(e) => handleModalityChange(e.target.value)}
                style={{
                  border: 'none',
                  background: 'transparent',
                  color: 'inherit',
                  fontWeight: 700,
                  fontSize: '0.76rem',
                  cursor: 'pointer',
                  outline: 'none',
                }}
              >
                {MODALITY_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value} style={{ color: 'var(--text)', background: 'var(--surface)' }}>
                    {opt.label}
                  </option>
                ))}
              </select>
              {modalitySource === 'override' && <span style={{ fontSize: '0.68rem', opacity: 0.8 }}>(manual)</span>}
            </label>
          ) : (
            <span className={`badge-pill ${modalityMeta.badgeClass}`}>
              {modalityMeta.label}
            </span>
          )}

          {isIndoor && (
            <span className="badge-pill">
              <Home size={12} />
              <span>Indoor / Non-GPS ({isTimeAxis ? 'Time Axis' : 'Distance Axis'})</span>
            </span>
          )}

          {hrBasis && hrAvailable && (
            <span
              className="badge-pill"
              style={{
                background: 'var(--status-ok-bg)',
                borderColor: 'var(--status-ok-border)',
                color: 'var(--status-ok)',
              }}
              title={`Karvonen %HRR basis: Max HR ${hrBasis.hr_max} bpm (${hrBasis.hr_max_source}), Resting HR ${hrBasis.hr_rest} bpm (${hrBasis.hr_rest_source})`}
            >
              <HeartPulse size={12} />
              <span className="mono-num">
                HRR {hrBasis.hr_rest}–{hrBasis.hr_max} bpm
              </span>
              <span>
                ({hrBasis.hr_max_source === 'user_max_hr' ? 'user max' : hrBasis.hr_max_source === 'age_tanaka' ? 'Tanaka age' : 'default'}, {hrBasis.hr_rest_source === 'wellness_sync' ? 'Garmin rest' : hrBasis.hr_rest_source === 'user_resting_hr' ? 'user rest' : 'default rest'})
              </span>
            </span>
          )}

          <div style={{ display: 'inline-flex', alignItems: 'center', gap: '0.2rem', marginLeft: 'auto' }}>
            {[1, 2, 3, 4, 5].map((star) => {
              const active = star <= rating
              return (
                <button
                  key={star}
                  type="button"
                  onClick={() => handleRatingChange(star)}
                  disabled={Boolean(shareToken)}
                  style={{
                    background: 'none',
                    border: 'none',
                    cursor: shareToken ? 'default' : 'pointer',
                    padding: '0.12rem',
                    color: 'var(--status-warn)',
                    opacity: active ? 1 : 0.28,
                    display: 'inline-flex',
                  }}
                  title={shareToken ? `Rated ${rating}/5` : `Rate ${star} stars`}
                  aria-label={`Rate ${star} out of 5`}
                >
                  <Star size={16} fill={active ? 'currentColor' : 'none'} />
                </button>
              )
            })}
          </div>
        </div>

        {!hrAvailable && (
          <p className="hint" style={{ marginTop: '0.5rem', color: 'var(--status-warn)', display: 'flex', alignItems: 'center', gap: '0.4rem' }}>
            <AlertTriangle size={14} />
            <span>Heart-rate telemetry was not recorded for this activity; %HRR intensity zones and HR-based decoupling are unavailable.</span>
          </p>
        )}
      </section>

      {pairedSessions.length > 0 && (
        <section
          className="card"
          style={{
            borderLeft: '4px solid var(--status-purple)',
            background: 'var(--status-purple-bg)',
            borderColor: 'var(--status-purple-border)',
          }}
        >
          <h2 style={{ color: 'var(--status-purple)', marginBottom: '0.45rem', display: 'flex', alignItems: 'center', gap: '0.4rem' }}>
            <Link2 size={14} />
            <span>Paired Back-to-Back Exercise Sequence</span>
          </h2>
          {pairedSessions.map((pair, idx) => (
            <div key={idx} style={{ fontSize: '0.86rem', color: 'var(--text)', marginBottom: idx < pairedSessions.length - 1 ? '0.6rem' : 0 }}>
              <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap', marginBottom: '0.25rem' }}>
                <span className="badge-pill badge-modality-resistance">
                  {formatOrderPatternLabel(pair.order_pattern)}
                </span>
                <span>{pair.first_name} → {pair.second_name} ({pair.gap_minutes} min gap)</span>
                {pair.combined_bg_delta_mmol != null && (
                  <strong className="mono-num">Combined BG Δ: {formatGlucoseDelta(pair.combined_bg_delta_mmol, glucoseUnit)}</strong>
                )}
              </div>
              <p style={{ margin: 0, fontSize: '0.82rem', color: 'var(--text-secondary)' }}>{pair.clinical_note}</p>
            </div>
          ))}
        </section>
      )}

      {hasCGM && (
        <div className="analysis-tabs home-tabs">
          <button className={`home-tab ${analysisTab === 'general' ? 'home-tab--active' : ''}`} onClick={() => setAnalysisTab('general')} type="button">
            General
          </button>
          <button className={`home-tab ${analysisTab === 'diabetes' ? 'home-tab--active' : ''}`} onClick={() => setAnalysisTab('diabetes')} type="button">
            {hasInsulin ? 'Diabetes' : 'Glucose'}
          </button>
        </div>
      )}

      {analysisTab === 'general' ? (
        <>
          <section className="analysis-stats-grid">
            {metrics.distance_km != null && Number(metrics.distance_km) > 0.05 && (
              <Stat label="Distance" value={fmt(metrics.distance_km, 2, ' km')} />
            )}
            <Stat label="Duration" value={fmt(metrics.duration_h, 2, ' h')} />
            {telemetrySummary.avg_pace_min_km != null && (sportType === 'running' || sportType === 'walking' || sportType === 'hiking') && (
              <Stat label="Avg Pace" value={formatPaceMinKm(telemetrySummary.avg_pace_min_km)} />
            )}
            {telemetrySummary.avg_power_w != null && (
              <Stat label="Avg / Peak Power" value={`${formatPowerW(telemetrySummary.avg_power_w)}${telemetrySummary.max_power_w != null ? ` / ${formatPowerW(telemetrySummary.max_power_w)}` : ''}`} />
            )}
            {telemetrySummary.avg_cadence != null && (
              <Stat label="Avg Cadence" value={formatCadence(telemetrySummary.avg_cadence, telemetrySummary.cadence_unit)} />
            )}
            <Stat label="Average HR" value={hrAvailable ? fmt(metrics.avg_hr, 0, ' bpm') : 'Unavailable'} />
            {showGpsMap && (
              <Stat
                label="Weather stress"
                value={`${fmt(metrics.weather_stress_score, 0)}${metrics.weather_stress_band ? ` (${metrics.weather_stress_band})` : ''}`}
              />
            )}
          </section>

          {showGpsMap && (
            <ChartCard
              title="Route Map"
              description="Shows the GPS route of the activity, coloured by personalized %HRR intensity, with hourly position markers where available."
              empty={!mapTrack.length ? 'No route map data available.' : null}
            >
              <RouteMap track={mapTrack} hourMarkers={mapHourMarkers} allowBgToggle={false} modeKey="general" hrBasis={hrBasis} />
            </ChartCard>
          )}

          <section className="analysis-chart-grid">
            <ChartCard
              title="Activity Timeline"
              description={
                isTimeAxis
                  ? 'Plots heart rate (and power when available) against elapsed time for this indoor/non-GPS session.'
                  : 'Plots altitude and heart rate against distance so you can see how terrain and effort changed across the activity.'
              }
              empty={!activityRows.length ? 'No activity series available.' : null}
            >
              <ResponsiveContainer width="100%" height={290}>
                <LineChart data={activityRows} syncId="activitySync" syncMethod="value" margin={DISTANCE_CHART_MARGIN}>
                  <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                  <XAxis dataKey={xKey} type="number" domain={distanceDomain} ticks={distanceTicks} allowDataOverflow tickFormatter={formatXTick} unit={xUnit} />
                  <YAxis
                    yAxisId="alt"
                    orientation="left"
                    width={DISTANCE_LEFT_Y_WIDTH}
                    tickFormatter={(v) => num(v, 0)}
                    unit={isTimeAxis && telemetrySummary.avg_power_w != null ? ' W' : 'm'}
                  />
                  <YAxis yAxisId="hr" orientation="right" width={DISTANCE_RIGHT_Y_WIDTH} tickFormatter={(v) => num(v, 0)} unit=" bpm" />
                  <Tooltip
                    labelFormatter={formatXLabel}
                    formatter={(value, name) => {
                      if (value == null || Number.isNaN(Number(value))) return ['n/a', name]
                      if (name === 'HR') return [`${num(value, 0)} bpm`, name]
                      if (name === 'Power') return [`${num(value, 0)} W`, name]
                      if (name === 'Altitude') return [`${num(value, 0)} m`, name]
                      return [value, name]
                    }}
                  />
                  <Legend />
                  {isTimeAxis && telemetrySummary.avg_power_w != null ? (
                    <Line yAxisId="alt" type="monotone" dataKey="power_w" name="Power" stroke="#2563eb" dot={false} strokeWidth={2} />
                  ) : !isTimeAxis ? (
                    <Line yAxisId="alt" type="monotone" dataKey="altitude_m" name="Altitude" stroke="#5a6f85" dot={false} strokeWidth={2} />
                  ) : null}
                  {hrAvailable && (
                    <Line yAxisId="hr" type="monotone" dataKey="hr" name="HR" stroke="#ef5b0c" dot={false} strokeWidth={2} />
                  )}
                </LineChart>
              </ResponsiveContainer>
            </ChartCard>

            {showGpsMap && (
              <ChartCard
                title="Weather Along Route"
                description="Shows temperature, apparent temperature, wind speed, and headwind exposure over the course of the route."
                empty={!weatherChartRows.length ? 'No weather points available.' : null}
              >
                <ResponsiveContainer width="100%" height={290}>
                  <ComposedChart data={weatherChartRowsSmoothed} syncId="activitySync" syncMethod="value" margin={DISTANCE_CHART_MARGIN}>
                    <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                    <XAxis dataKey="distance_km" type="number" domain={distanceDomain} ticks={distanceTicks} allowDataOverflow tickFormatter={formatDistanceTick} unit=" km" />
                    <YAxis yAxisId="temp" orientation="left" width={DISTANCE_LEFT_Y_WIDTH} domain={['dataMin - 1', 'dataMax + 1']} tickFormatter={(v) => num(v, 1)} unit="°C" />
                    <YAxis yAxisId="wind" orientation="right" width={DISTANCE_RIGHT_Y_WIDTH} tickFormatter={(v) => num(v, 1)} unit=" km/h" />
                    <Tooltip labelFormatter={(v) => `${num(v, 2)} km`} />
                    <Legend />
                    <Line yAxisId="temp" type="monotone" dataKey="temp_c" name="Temp" stroke="#007f8a" dot={false} connectNulls strokeWidth={2.6} />
                    <Line yAxisId="temp" type="monotone" dataKey="apparent_c" name="Apparent" stroke="#7b8ea2" dot={false} connectNulls strokeDasharray="5 4" strokeWidth={1.8} />
                    <Bar yAxisId="wind" dataKey="wind_kph" name="Wind" fill="rgba(239,91,12,0.45)" barSize={8} />
                    <Line yAxisId="wind" type="monotone" dataKey="headwind_kph" name="Headwind" stroke="#c64200" dot={false} strokeWidth={2} />
                  </ComposedChart>
                </ResponsiveContainer>
              </ChartCard>
            )}

            <ChartCard
              title="Stress and Decoupling"
              description={`Compares observed heart rate with expected heart rate (${payload.stressAnalytics?.mode === 'power' ? 'power regression' : payload.stressAnalytics?.mode === 'hr_drift' ? 'indoor HR-drift baseline' : 'effort regression'}) as a proxy for physiological strain.`}
              empty={!stressRows.length ? 'No stress analytics series available.' : null}
            >
              <ResponsiveContainer width="100%" height={290}>
                <LineChart data={stressRows} syncId="activitySync" syncMethod="value" margin={DISTANCE_CHART_MARGIN}>
                  <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                  <XAxis dataKey={xKey} type="number" domain={distanceDomain} ticks={distanceTicks} allowDataOverflow tickFormatter={formatXTick} unit={xUnit} />
                  <YAxis yAxisId="hr" orientation="left" width={DISTANCE_LEFT_Y_WIDTH} tickFormatter={(v) => num(v, 0)} unit=" bpm" />
                  <YAxis yAxisId="res" orientation="right" width={DISTANCE_RIGHT_Y_WIDTH} tickFormatter={(v) => num(v, 1)} unit=" bpm" />
                  <Tooltip labelFormatter={formatXLabel} />
                  <Legend />
                  <Line yAxisId="hr" type="monotone" dataKey="hr" name="Observed HR" stroke="#ef5b0c" dot={false} strokeWidth={2} />
                  <Line yAxisId="hr" type="monotone" dataKey="expected_hr" name="Expected HR" stroke="#5f7a96" dot={false} strokeDasharray="5 4" strokeWidth={2} />
                  <Line yAxisId="res" type="monotone" dataKey="residual_bpm" name="Residual" stroke="#0a8f8f" dot={false} strokeWidth={2} />
                </LineChart>
              </ResponsiveContainer>
            </ChartCard>

            <ChartCard
              title="Decoupling Trend"
              description="Summarises how decoupling scores and elevated-strain minutes change across recent walks."
              empty={!trendRows.length ? 'No trend rows available yet.' : null}
            >
              <ResponsiveContainer width="100%" height={290}>
                <ComposedChart data={trendChartRows} margin={DISTANCE_CHART_MARGIN}>
                  <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                  <XAxis
                    dataKey="x_index"
                    type="number"
                    domain={trendDomain}
                    ticks={trendTicks}
                    allowDataOverflow
                    tickFormatter={(v) => trendTickLabelByIndex.get(v) || ''}
                  />
                  <YAxis yAxisId="score" orientation="left" domain={[0, 100]} />
                  <YAxis yAxisId="mins" orientation="right" />
                  <Tooltip labelFormatter={(v) => trendTickLabelByIndex.get(v) || String(v)} />
                  <Legend />
                  <Line yAxisId="score" type="monotone" dataKey="score" name="Score" stroke="#0a8f8f" strokeWidth={2} />
                  <Bar yAxisId="mins" dataKey="elevated_minutes" name="Elevated minutes" fill="rgba(239,91,12,0.45)" barSize={18} />
                </ComposedChart>
              </ResponsiveContainer>
            </ChartCard>
          </section>

          <section className="card">
            <h2>Stress Summary</h2>
            <div className="analysis-summary-row">
              <span>Decoupling score:</span>
              <strong>{fmt(stressSummary.score, 0)}{stressSummary.band ? ` (${stressSummary.band})` : ''}</strong>
            </div>
            <div className="analysis-summary-row">
              <span>Elevated minutes:</span>
              <strong>{fmt(stressSummary.elevated_minutes, 0, ' min')}</strong>
            </div>
            <div className="analysis-summary-row">
              <span>Max residual:</span>
              <strong>{fmt(stressSummary.max_residual_bpm, 1, ' bpm')}</strong>
            </div>
          </section>

          <section className="card">
            <h2>Recent Stress Trend</h2>
            {!trendRows.length ? (
              <p className="empty">No trend rows available yet.</p>
            ) : (
              <div className="trend-table-wrap">
                <table className="trend-table">
                  <thead>
                    <tr>
                      <th>Date</th>
                      <th>Walk</th>
                      <th>Score</th>
                      <th>Band</th>
                      <th>Elevated min</th>
                    </tr>
                  </thead>
                  <tbody>
                    {trendRows.map((row) => (
                      <tr key={`${row.walk_id}-${row.start_time || row.date || ''}`}>
                        <td>{row.date || 'n/a'}</td>
                        <td>{row.name || row.walk_id || 'n/a'}</td>
                        <td>{fmt(row.score, 0)}</td>
                        <td>{row.band || 'n/a'}</td>
                        <td>{fmt(row.elevated_minutes, 0)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </>
      ) : (
        <>
          <section className="analysis-stats-grid">
            <Stat label="BG Delta" value={formatGlucoseDelta(metrics.bg_delta, glucoseUnit)} />
            <Stat label="Time in range" value={fmt(metrics.tir_pct, 0, '%')} />
            {hasInsulin && (
              <Stat
                label="Insulin stress"
                value={`${fmt(insulinStressSummary.stress_multiplier, 2, 'x')}${insulinStressSummary.band ? ` (${insulinStressSummary.band})` : ''}`}
              />
            )}
            {hasPump && (
              <Stat
                label={hasClosedLoop ? 'AID / SmartGuard' : 'Pump Suspend'}
                value={smartguardSummary.any_activity ? `${fmt(smartguardSummary.predicted_low_suspend_count, 0)} predicted-low` : 'No events'}
              />
            )}
          </section>

          {showGpsMap && (
            <ChartCard
              title="Route Map"
              description="Shows the GPS route with both personalized %HRR and glucose colouring modes."
              empty={!mapTrack.length ? 'No route map data available.' : null}
            >
              <RouteMap track={mapTrack} hourMarkers={mapHourMarkers} allowBgToggle modeKey="diabetes" hrBasis={hrBasis} />
            </ChartCard>
          )}

          <section className="analysis-chart-grid">
            <ChartCard
              title={isTimeAxis ? 'Heart Rate and BG (Time Axis)' : 'Elevation, HR, and BG'}
              description={
                isTimeAxis
                  ? 'Combines heart rate (and power when available) with blood glucose over elapsed time.'
                  : 'Combines altitude, heart rate, and glucose so you can spot where climbs and effort coincide with glucose movement.'
              }
              empty={!elevationHrBgChartRows.length || !elevationHrBgChartRows.some((row) => row.bg != null) ? 'No combined effort/HR/BG points available.' : null}
            >
              <ResponsiveContainer width="100%" height={290}>
                <LineChart data={elevationHrBgChartRows} syncId="activitySync" syncMethod="value" margin={DISTANCE_CHART_MARGIN}>
                  <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                  <XAxis dataKey={xKey} type="number" domain={distanceDomain} ticks={distanceTicks} allowDataOverflow tickFormatter={formatXTick} unit={xUnit} />
                  <YAxis yAxisId="alt" orientation="left" width={DISTANCE_LEFT_Y_WIDTH} tickFormatter={(v) => num(v, 0)} unit={isTimeAxis && telemetrySummary.avg_power_w != null ? ' W' : ' m'} />
                  <YAxis yAxisId="hr" orientation="right" width={DISTANCE_RIGHT_Y_WIDTH} tickFormatter={(v) => num(v, 0)} unit=" bpm" />
                  <YAxis yAxisId="bg" orientation="right" width={0} hide tickFormatter={(v) => num(v, bgDecimals)} unit={` ${glucoseUnit}`} />
                  <Tooltip labelFormatter={formatXLabel} />
                  <Legend />
                  {isTimeAxis && telemetrySummary.avg_power_w != null ? (
                    <Line yAxisId="alt" type="monotone" dataKey="power_w" name="Power (W)" stroke="#2563eb" dot={false} strokeWidth={2} connectNulls />
                  ) : !isTimeAxis ? (
                    <Line yAxisId="alt" type="monotone" dataKey="altitude_m" name="Altitude" stroke="#5a6f85" dot={false} strokeWidth={2} connectNulls />
                  ) : null}
                  {hrAvailable && (
                    <Line yAxisId="hr" type="monotone" dataKey="hr" name="HR" stroke="#ef5b0c" dot={false} strokeWidth={2} connectNulls />
                  )}
                  <Line yAxisId="bg" type="monotone" dataKey="bg" name={`BG (${glucoseUnit})`} stroke="#7d00b8" dot={false} strokeWidth={2} connectNulls />
                </LineChart>
              </ResponsiveContainer>
            </ChartCard>

        <ChartCard
          title={hasInsulin ? "Glucose and Insulin" : "Glucose Trend"}
          description={hasInsulin ? "Overlays glucose readings, basal insulin, recorded boluses, and estimated active bolus insulin across the route distance." : "Plots glucose readings across the route distance to help analyze fueling and metabolic response."}
          empty={!glucoseChartRows.length ? (hasInsulin ? 'No BG/insulin points available.' : 'No glucose points available.') : null}
        >
          {hasInsulin && (
            <div className="insulin-controls-panel">
              {insulinProfile && (
                <div className="insulin-profile-badge">
                  <span className="insulin-profile-name">{insulinProfile.name}</span>
                  <span className="insulin-profile-detail">
                    onset {insulinProfile.onsetMins} min · early action {insulinProfile.earlyActionMins} min ·
                    peak {num(insulinProfile.peakMinHours, 1)}–{num(insulinProfile.peakMaxHours, 1)} h ·
                    duration {num(insulinProfile.durationMinHours, 1)}–{num(insulinProfile.durationMaxHours, 1)} h
                  </span>
                </div>
              )}
              <div className="insulin-decay-control">
                <label>Insulin model: {insulinModelMode === INSULIN_MODEL_SMARTGUARD ? 'SmartGuard-adjusted' : 'Normal basal/bolus'}</label>
                <button className="btn-secondary" type="button" onClick={() => setShowInsulinModelModal(true)}>Change model</button>
              </div>
              <div className="insulin-decay-control">
                <label htmlFor="effort-hr-reference-range">HR reference: {num(effortHrReference, 0)} bpm</label>
                <input
                  id="effort-hr-reference-range"
                  type="range"
                  min={EFFORT_HR_REFERENCE_MIN}
                  max={EFFORT_HR_REFERENCE_MAX}
                  step={5}
                  value={effortHrReference}
                  onChange={(e) => setEffortHrReference(Number(e.target.value))}
                />
              </div>
              <div className="insulin-decay-control">
                <label htmlFor="effort-scale-min-range">Effort floor: {num(effortScaleMin, 2)}x</label>
                <input
                  id="effort-scale-min-range"
                  type="range"
                  min={EFFORT_SCALE_MIN_MIN}
                  max={Math.min(EFFORT_SCALE_MIN_MAX, effortScaleMax - 0.1)}
                  step={0.05}
                  value={effortScaleMin}
                  onChange={(e) => setEffortScaleMin(Number(e.target.value))}
                />
              </div>
              <div className="insulin-decay-control">
                <label htmlFor="effort-scale-max-range">Effort ceiling: {num(effortScaleMax, 2)}x</label>
                <input
                  id="effort-scale-max-range"
                  type="range"
                  min={Math.max(EFFORT_SCALE_MAX_MIN, effortScaleMin + 0.1)}
                  max={EFFORT_SCALE_MAX_MAX}
                  step={0.05}
                  value={effortScaleMax}
                  onChange={(e) => setEffortScaleMax(Number(e.target.value))}
                />
              </div>
              <p className="insulin-controls-note">These analytics controls are saved in this browser. Derived analytics remain computed from source data on demand.</p>
            </div>
          )}

          {hasPump && !!smartguardMarkerRows.length && (
            <div className="insulin-marker-legend" aria-label="SmartGuard markers">
              <span><i className="marker marker-predicted" />SmartGuard predicted-low suspend</span>
              <span><i className="marker marker-suspend" />SmartGuard suspend</span>
              <span><i className="marker marker-resume" />SmartGuard resume</span>
            </div>
          )}

          {showInsulinModelModal && (
            <div className="modal-overlay" role="dialog" aria-modal="true" aria-label="Select insulin model">
              <div className="modal-panel">
                <h3>Select Insulin Model</h3>
                <p className="modal-copy">
                  Normal mode uses the effort-adjusted bolus decay model. SmartGuard-adjusted mode applies suspend-state dampening when SmartGuard suspend events are present.
                </p>
                <label className="modal-option">
                  <input
                    type="radio"
                    name="insulin-model-mode"
                    checked={insulinModelMode === INSULIN_MODEL_NORMAL}
                    onChange={() => setInsulinModelMode(INSULIN_MODEL_NORMAL)}
                  />
                  <span>Normal basal/bolus model</span>
                </label>
                <label className="modal-option">
                  <input
                    type="radio"
                    name="insulin-model-mode"
                    checked={insulinModelMode === INSULIN_MODEL_SMARTGUARD}
                    onChange={() => setInsulinModelMode(INSULIN_MODEL_SMARTGUARD)}
                  />
                  <span>SmartGuard-adjusted model</span>
                </label>
                <div className="modal-actions">
                  <button className="btn-primary" type="button" onClick={() => setShowInsulinModelModal(false)}>Apply</button>
                </div>
              </div>
            </div>
          )}

          <ResponsiveContainer width="100%" height={290}>
            <ComposedChart
              data={glucoseInsulinChartRows}
              syncId="activitySync"
              syncMethod="value"
              margin={DISTANCE_CHART_MARGIN}
              onMouseMove={(state) => {
                if (state?.activePayload?.[0]?.payload?.[xKey] != null) {
                  setActiveDistance(state.activePayload[0].payload[xKey])
                }
              }}
              onMouseLeave={() => setActiveDistance(null)}
            >
              <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
              <XAxis dataKey={xKey} type="number" domain={distanceDomain} ticks={distanceTicks} allowDataOverflow tickFormatter={formatXTick} unit={xUnit} />
              <YAxis yAxisId="bg" orientation="left" width={DISTANCE_LEFT_Y_WIDTH} tickFormatter={(v) => num(v, bgDecimals)} unit={` ${glucoseUnit}`} />
              {hasInsulin && (
                <YAxis yAxisId="ins" orientation="right" width={DISTANCE_RIGHT_Y_WIDTH} domain={[0, INSULIN_AXIS_MAX]} tickFormatter={(v) => num(v, 1)} unit=" U/h" />
              )}
              <Tooltip
                labelFormatter={formatXLabel}
                formatter={(value, name, item) => {
                  if (name === 'Bolus') {
                    return [`${num(item?.payload?.bolus, 1)} U`, name]
                  }
                  if (name === 'Bolus decay') {
                    return [`${num(value, 2)} U`, name]
                  }
                  if (name === 'Basal rate') {
                    return [`${num(value, 2)} U/h`, name]
                  }
                  return [value, name]
                }}
              />
              <Legend />
              {hasPump && smartguardMarkerRows.map((row, idx) => {
                const state = row.state || 'other'
                const stroke = state === 'predicted_low_suspend'
                  ? '#be2f2f'
                  : state === 'suspend'
                    ? '#d16a00'
                    : state === 'resume'
                      ? '#1f8a5b'
                      : '#7b8ea2'
                const dash = state === 'predicted_low_suspend' ? '1 0' : '5 4'
                const markerX = row[xKey]
                const proximity = isTimeAxis ? 2.0 : 0.08
                const showPredictedLabel = state === 'predicted_low_suspend' && (
                  predictedLowMarkerCount <= 3
                  || (activeDistance != null && Math.abs(Number(markerX) - Number(activeDistance)) <= proximity)
                )
                const label = state === 'predicted_low_suspend'
                  && showPredictedLabel
                  ? {
                    value: 'PLGM',
                    position: 'insideTop',
                    fill: '#be2f2f',
                    fontSize: 10,
                    fontWeight: 700,
                  }
                  : undefined
                return (
                  <ReferenceLine
                    key={`smartguard-marker-${idx}`}
                    x={markerX}
                    yAxisId="ins"
                    stroke={stroke}
                    strokeWidth={1.7}
                    strokeDasharray={dash}
                    label={label}
                    ifOverflow="extendDomain"
                  />
                )
              })}
              {activityFoodMarkers.map((fm) => (
                <ReferenceLine
                  key={`activity-food-${fm.id}`}
                  x={fm.x}
                  yAxisId="bg"
                  stroke="#f97316"
                  strokeWidth={1.6}
                  strokeDasharray="3 3"
                  label={{
                    value: fm.label,
                    position: 'insideTopRight',
                    fill: '#f97316',
                    fontSize: 10,
                    fontWeight: 700,
                  }}
                />
              ))}
              <Line yAxisId="bg" type="monotone" dataKey="bg" name={`BG (${glucoseUnit})`} stroke="#7d00b8" dot={false} strokeWidth={2} connectNulls />
              {hasInsulin && (
                <>
                  <Area yAxisId="ins" type="stepAfter" dataKey="basal" name="Basal rate" stroke="#00745a" fill="rgba(0,116,90,0.22)" connectNulls strokeWidth={1.8} />
                  <Line yAxisId="ins" type="monotone" dataKey="bolus_decay" name="Bolus decay" stroke="#1f6feb" dot={false} strokeWidth={1.8} connectNulls />
                  <Bar
                    yAxisId="ins"
                    dataKey="bolus_display"
                    name="Bolus"
                    fill="#003f91"
                    stroke="#002f6b"
                    strokeWidth={1}
                    barSize={11}
                    shape={(props) => <BolusBarShape {...props} activeDistance={activeDistance} />}
                  />
                </>
              )}
            </ComposedChart>
          </ResponsiveContainer>
        </ChartCard>

      </section>

      {activityFoodEntries.length > 0 && (
        <section className="card">
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.65rem', flexWrap: 'wrap', marginBottom: '0.7rem' }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
              <UtensilsCrossed size={16} style={{ color: '#f97316' }} />
              <h2 style={{ margin: 0 }}>Fueling &amp; Food Around This Activity</h2>
              <span className="badge-pill mono-num">
                {activityFoodEntries.length} {activityFoodEntries.length === 1 ? 'item' : 'items'}
                {activityFoodStats.totalCarbs > 0 ? ` · ${activityFoodStats.totalCarbs}g carbs` : ''}
                {activityFoodStats.carbsPerHr != null ? ` · ${activityFoodStats.carbsPerHr}g/h during` : ''}
              </span>
            </div>
          </div>
          <div className="food-entries-list">
            {activityFoodEntries.map((item) => {
              const dt = new Date(item.logged_at_utc)
              const timeStr = Number.isNaN(dt.getTime())
                ? String(item.logged_at_utc || '').slice(11, 16)
                : dt.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
              const timingLabel =
                item.timing === 'pre'
                  ? 'Pre-activity'
                  : item.timing === 'during'
                    ? 'During'
                    : item.timing === 'post'
                      ? 'Post-activity'
                      : 'Same day'
              return (
                <div key={item.id} className="food-entry-row" style={{ padding: '0.58rem 0.8rem' }}>
                  <div className="food-entry-main">
                    <div className="food-entry-title-line">
                      <span className="mono-num food-entry-time">{timeStr}</span>
                      <strong className="food-entry-name">{item.description}</strong>
                      <span className="badge-pill">{timingLabel}</span>
                    </div>
                    <div className="food-entry-meta">
                      {item.amount != null && (
                        <span className="mono-num">
                          {item.amount} {item.unit || 'serving'}
                        </span>
                      )}
                      {item.carbs_g != null && (
                        <span className="mono-num food-entry-carbs">{item.carbs_g}g carbs</span>
                      )}
                      {item.timing === 'during' && (isTimeAxis ? item.elapsed_min : item.distance_km) != null && (
                        <span className="mono-num">
                          @ {isTimeAxis ? `${Number(item.elapsed_min).toFixed(0)} min` : `${Number(item.distance_km).toFixed(2)} km`}
                        </span>
                      )}
                      {item.location_label && (
                        <span className="food-entry-loc">
                          <MapPin size={12} />
                          <span>{item.location_label}</span>
                        </span>
                      )}
                    </div>
                  </div>
                </div>
              )
            })}
          </div>
        </section>
      )}

      {hasBgInsights && (phaseRows.length > 0 || intensityRows.length > 0) && (
        <section className="card">
          <h2>Training Insights</h2>
          <div className="insights-charts-row">
            {phaseRows.length > 0 && (
              <div className="insights-chart-half">
                <ResponsiveContainer width="100%" height={220}>
                  <BarChart data={phaseRows} margin={{ top: 20, right: 16, left: 8, bottom: 8 }}>
                    <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                    <XAxis dataKey="label" tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} />
                    <YAxis tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} unit={` ${glucoseUnit}/h`} width={70} />
                    <Tooltip formatter={(v) => [`${fmt(v, bgSlopeDecimals)} ${glucoseUnit}/h`, 'Slope']} />
                    <Bar dataKey="slope_display" name="BG slope" label={{ position: 'top', fontSize: 10, fill: chartTheme.axis, formatter: (v) => fmt(v, bgSlopeDecimals) }}>
                      {phaseRows.map((row, i) => {
                        const colors = ['#7986cb', '#9c27b0', '#26a69a']
                        return <Cell key={i} fill={colors[i % colors.length]} />
                      })}
                    </Bar>
                    <text x="50%" y={12} textAnchor="middle" fill={chartTheme.axis} fontSize={12}>Glucose Response By Phase</text>
                  </BarChart>
                </ResponsiveContainer>
              </div>
            )}
            {intensityRows.length > 0 && (
              <div className="insights-chart-half">
                <ResponsiveContainer width="100%" height={220}>
                  <ComposedChart data={intensityRows} margin={{ top: 20, right: 50, left: 8, bottom: 8 }}>
                    <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                    <XAxis dataKey="zone" tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} />
                    <YAxis yAxisId="sd" orientation="left" tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} label={{ value: `BG SD (${glucoseUnit})`, angle: -90, position: 'insideLeft', offset: 10, style: { fontSize: 10, fill: chartTheme.axis } }} />
                    <YAxis yAxisId="slope" orientation="right" tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} label={{ value: `BG slope (${glucoseUnit}/h)`, angle: 90, position: 'insideRight', offset: 12, style: { fontSize: 10, fill: chartTheme.axis } }} />
                    <Tooltip />
                    <Legend wrapperStyle={{ fontSize: 11 }} />
                    <Bar yAxisId="sd" dataKey="bg_std_display" name="BG SD" fill="#ef5b0c" barSize={24} />
                    <Line yAxisId="slope" type="monotone" dataKey="bg_slope_display" name="BG Slope" stroke="#0a8f8f" strokeWidth={2} dot={{ r: 3 }} />
                    <text x="50%" y={12} textAnchor="middle" fill={chartTheme.axis} fontSize={12}>HR Zone vs Glucose Stability</text>
                  </ComposedChart>
                </ResponsiveContainer>
              </div>
            )}
          </div>
          {insightLines.length > 0 && (
            <div className="trend-table-wrap" style={{ marginTop: '0.8rem' }}>
              <table className="trend-table">
                <tbody>
                  {insightLines.map((line, idx) => (
                    <tr key={`insight-${idx}`}><td>{line}</td></tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}

      {hasBgInsights ? (
        <section className="card">
          <h2>Phase And Intensity Breakdown</h2>
          {phaseRows.length ? (
            <div className="trend-table-wrap">
              <table className="trend-table">
                <thead>
                  <tr>
                    <th>Phase</th>
                    <th>Samples</th>
                    <th>Delta</th>
                    <th>Slope / h</th>
                  </tr>
                </thead>
                <tbody>
                  {phaseRows.map((row) => (
                    <tr key={row.key || row.label}>
                      <td>{row.label || row.key || 'n/a'}</td>
                      <td>{fmt(row.count, 0)}</td>
                      <td>{formatGlucoseDelta(row.delta, glucoseUnit)}</td>
                      <td>{formatGlucoseSlope(row.slope_per_hour, glucoseUnit)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : null}

          {intensityRows.length ? (
            <div className="trend-table-wrap" style={{ marginTop: phaseRows.length ? '0.9rem' : 0 }}>
              <table className="trend-table">
                <thead>
                  <tr>
                    <th>%HRR Zone</th>
                    <th>BPM Range</th>
                    <th>Minutes (% Time)</th>
                    <th>BG Volatility ({glucoseUnit})</th>
                    <th>Slope / h</th>
                  </tr>
                </thead>
                <tbody>
                  {intensityRows.map((row) => (
                    <tr key={row.zone || 'zone'}>
                      <td>{row.label || row.zone || 'n/a'}</td>
                      <td>{row.bpm_range || '—'}</td>
                      <td>{fmt(row.minutes, 1)}{row.pct_time != null ? ` (${fmt(row.pct_time, 0)}%)` : ''}</td>
                      <td>{fmt(row.bg_std_display, bgSlopeDecimals)}</td>
                      <td>{formatGlucoseSlope(row.bg_slope_per_hour, glucoseUnit)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : null}
        </section>
      ) : (
        <section className="card">
          <h2>Phase And Intensity Breakdown</h2>
          <p className="empty">BG-linked training insights are hidden because glucose data is missing for this walk.</p>
        </section>
      )}

      {analysisTab === 'diabetes' && (
        !hasInsulin ? (
          <section className="card">
            <h2>Glucose Summary</h2>
            <div className="analysis-summary-row">
              <span>Time in target ({formatGlucose(userSettings.target_low_mmol ?? 4.0, glucoseUnit, false)}–{formatGlucose(userSettings.target_high_mmol ?? 8.0, glucoseUnit)}):</span>
              <strong>{fmt(metrics.tir_pct, 0, '%')}</strong>
            </div>
            <div className="analysis-summary-row">
              <span>Glucose change:</span>
              <strong style={{ color: metrics.bg_delta < 0 ? '#1f8a5b' : metrics.bg_delta > 0 ? '#d16a00' : 'inherit' }}>
                {formatGlucoseDelta(metrics.bg_delta, glucoseUnit, true)}
              </strong>
            </div>
          </section>
        ) : (
          <section className="card">
            <h2>Diabetes Summary</h2>
            <div className="analysis-summary-row">
              <span>Insulin stress multiplier:</span>
              <strong>{fmt(insulinStressSummary.stress_multiplier, 2, 'x')}{insulinStressSummary.band ? ` (${insulinStressSummary.band})` : ''}</strong>
            </div>
            <div className="analysis-summary-row">
              <span>IOB overlap:</span>
              <strong>{fmt(insulinStressSummary.overlap_minutes, 0, ' min')}</strong>
            </div>
            <div className="analysis-summary-row">
              <span>Peak IOB proxy:</span>
              <strong>{fmt(insulinStressSummary.peak_iob_units_proxy, 2, ' U')}</strong>
            </div>
            {hasPump && (
              <>
                <div className="analysis-summary-row">
                  <span>SmartGuard predicted-low suspend:</span>
                  <strong>{fmt(smartguardSummary.predicted_low_suspend_count, 0)}</strong>
                </div>
                <div className="analysis-summary-row">
                  <span>SmartGuard suspend/resume:</span>
                  <strong>{fmt(smartguardSummary.suspend_count, 0)} / {fmt(smartguardSummary.resume_count, 0)}</strong>
                </div>
              </>
            )}
          </section>
        )
      )}

      {/* Glucose Risk Profile */}
      <section className="card">
        <h2>{hasInsulin ? "Glucose Risk Profile" : "Glucose Response"}</h2>
        {riskProfile ? (
          <>
            {riskProfile.modality_summary && (
              <div style={{ marginBottom: '0.75rem', padding: '0.6rem 0.85rem', borderRadius: 'var(--radius)', background: modalityMeta.bg, borderLeft: `3px solid ${modalityMeta.color}`, fontSize: '0.85rem', color: 'var(--text)' }}>
                <strong style={{ color: modalityMeta.color }}>{modalityMeta.label} Modality Context:</strong>{' '}
                {riskProfile.modality_summary}
              </div>
            )}
            <div className="analysis-summary-row">
              <span>Pre-activity BG:</span>
              {riskProfile.prewalk.bg_at_start != null ? (
                hasInsulin ? (
                  <strong style={{
                    color: riskProfile.prewalk.assessment === 'optimal' ? '#1f8a5b'
                      : riskProfile.prewalk.assessment === 'low' ? '#be2f2f'
                      : riskProfile.prewalk.assessment === 'contraindicated_cl' ? '#be2f2f'
                      : '#d16a00',
                  }}>
                    {formatGlucose(riskProfile.prewalk.bg_at_start, glucoseUnit)}
                    {' '}({riskProfile.prewalk.assessment === 'optimal' ? `in target ${formatGlucose(7, glucoseUnit, false)}–${formatGlucose(10, glucoseUnit)}`
                      : riskProfile.prewalk.assessment === 'low' ? 'below target — hypo risk elevated'
                      : riskProfile.prewalk.assessment === 'contraindicated_cl' ? 'CL contraindication — delay walk until BG reduced'
                      : 'above target'})
                  </strong>
                ) : (
                  <strong>{formatGlucose(riskProfile.prewalk.bg_at_start, glucoseUnit)}</strong>
                )
              ) : <strong>n/a</strong>}
            </div>
            {hasClosedLoop && riskProfile.prewalk.assessment === 'contraindicated_cl' && (
              <div style={{ margin: '0.4rem 0 0.6rem', padding: '0.5rem 0.7rem', background: 'rgba(190,47,47,0.08)', borderRadius: '4px', borderLeft: '3px solid #be2f2f' }}>
                <strong style={{ color: '#be2f2f' }}>Closed-loop contraindication</strong>
                <span style={{ fontSize: '0.85rem', marginLeft: '0.4rem' }}>Do not start walk until BG is below {formatGlucose(15.0, glucoseUnit)}. Significant hyperglycaemia is a hard stop for closed-loop exercise (Zaharieva et al. 2020, Table 3).</span>
              </div>
            )}
            {hasInsulin && riskProfile.prewalk.iob_at_start != null && (
              <div className="analysis-summary-row">
                <span>IOB at walk start:</span>
                <strong style={{
                  color: riskProfile.prewalk.iob_flag === 'high'
                    ? '#be2f2f'
                    : riskProfile.prewalk.iob_flag === 'moderate'
                      ? '#d16a00'
                      : '#1f8a5b',
                }}>
                  {fmt(riskProfile.prewalk.iob_at_start, 1)} U
                  {riskProfile.prewalk.iob_flag === 'high'
                    ? ' — high, significant hypo risk during activity'
                    : riskProfile.prewalk.iob_flag === 'moderate'
                      ? ' — moderate, consider reducing bolus or taking carbs'
                      : ' — low'}
                </strong>
              </div>
            )}
            <div className="analysis-summary-row">
              <span>During-walk drop rate:</span>
              {riskProfile.during.drop_rate_mmol_h != null ? (
                hasInsulin ? (
                  <strong style={{ color: riskProfile.during.drop_flag === 'rapid' ? '#be2f2f' : riskProfile.during.drop_flag === 'elevated' ? '#d16a00' : '#1f8a5b' }}>
                    {formatGlucoseSlope(riskProfile.during.drop_rate_mmol_h, glucoseUnit)}
                    {riskProfile.during.drop_flag === 'rapid' ? ' — rapid, high hypo risk' : riskProfile.during.drop_flag === 'elevated' ? ' — elevated, monitor closely' : ' — within normal range'}
                  </strong>
                ) : (
                  <strong>{formatGlucoseSlope(riskProfile.during.drop_rate_mmol_h, glucoseUnit)}</strong>
                )
              ) : <strong>n/a</strong>}
            </div>
            {/* N-02: First-30-min drop rate breakdown */}
            {hasInsulin && riskProfile.during.first_30_drop_rate != null && (
              <div className="analysis-summary-row" style={{ paddingLeft: '1rem', fontSize: '0.85rem', color: 'var(--text-muted)' }}>
                <span>↳ First 30 min:</span>
                <strong style={{ color: riskProfile.during.first_30_flag === 'rapid' ? '#be2f2f' : riskProfile.during.first_30_flag === 'elevated' ? '#d16a00' : 'inherit' }}>
                  {formatGlucoseSlope(riskProfile.during.first_30_drop_rate, glucoseUnit)}
                  {riskProfile.during.first_30_flag === 'rapid' ? ' — rapid early descent' : ''}
                </strong>
                {riskProfile.during.rest_drop_rate != null && (
                  <span style={{ marginLeft: '0.5rem', color: 'var(--text-muted)' }}>
                    · rest: {formatGlucoseSlope(riskProfile.during.rest_drop_rate, glucoseUnit)}
                  </span>
                )}
              </div>
            )}
            {hasInsulin && riskProfile.during.projected_hypo_min != null && riskProfile.during.drop_flag !== 'normal' && (
              <div className="analysis-summary-row">
                <span>Projected hypo ({formatGlucose(userSettings.hypo_threshold_mmol ?? 3.9, glucoseUnit)}) from walk end:</span>
                <strong style={{ color: '#be2f2f' }}>
                  {riskProfile.during.projected_hypo_min < 60
                    ? `${riskProfile.during.projected_hypo_min} min`
                    : `${fmt(riskProfile.during.projected_hypo_min / 60, 1)} h`}
                  {' '}at current rate
                </strong>
              </div>
            )}
            <div className="analysis-summary-row">
              <span>Post-walk BG:</span>
              <strong>{riskProfile.during.bg_at_end != null ? formatGlucose(riskProfile.during.bg_at_end, glucoseUnit) : 'n/a'}</strong>
            </div>
            <div className="analysis-summary-row">
              <span>Exercise intensity:</span>
              <strong style={{ textTransform: 'capitalize' }}>{riskProfile.during.intensity}</strong>
            </div>
            {/* N-03: IHE burst detection */}
            {riskProfile.during.ihe_burst_count > 0 && (
              <div className="analysis-summary-row">
                <span>High-intensity bursts (IHE):</span>
                <strong style={{ color: '#1f8a5b' }}>
                  {riskProfile.during.ihe_burst_count} burst{riskProfile.during.ihe_burst_count !== 1 ? 's' : ''} detected — associated with reduced glucose drop
                </strong>
              </div>
            )}
            {/* N-04: Post-exercise hyperglycaemia */}
            {hasInsulin && riskProfile.during.post_exercise_hyper && (
              <div style={{ marginTop: '0.6rem', padding: '0.5rem 0.7rem', background: 'rgba(209,106,0,0.08)', borderRadius: '4px', borderLeft: '3px solid #d16a00' }}>
                <strong style={{ color: '#d16a00' }}>Mild post-exercise hyperglycaemia</strong>
                <span style={{ fontSize: '0.85rem', marginLeft: '0.4rem' }}>
                  BG {formatGlucose(riskProfile.during.bg_at_end, glucoseUnit)} at walk end ({formatGlucose(8, glucoseUnit, false)}–{formatGlucose(12, glucoseUnit)} range). Consider a 10–15 min low-intensity cool-down to reduce BG gradually before stopping (Scott et al. 2021).
                </span>
              </div>
            )}
            {hasInsulin && riskProfile.recovery.early_carb_trigger_met && (
              <div style={{ marginTop: '0.6rem', padding: '0.5rem 0.7rem', background: 'rgba(209,106,0,0.08)', borderRadius: '4px', borderLeft: '3px solid #d16a00' }}>
                <strong style={{ color: '#d16a00' }}>Early-recovery carb trigger met</strong>
                <span style={{ fontSize: '0.85rem', marginLeft: '0.4rem' }}>BG fell below {formatGlucose(8.0, glucoseUnit)} within 2 h — carb intake recommended (Scott et al. 2021)</span>
              </div>
            )}
            {sensorGaps.length > 0 && (
              <div style={{ marginTop: '0.8rem' }}>
                <p style={{ fontWeight: 600, color: '#d16a00', marginBottom: '0.3rem' }}>Sensor gaps during walk ({sensorGaps.length})</p>
                <div className="trend-table-wrap">
                  <table className="trend-table">
                    <thead><tr><th>Start</th><th>End</th><th>Gap</th></tr></thead>
                    <tbody>
                      {sensorGaps.map((gap, i) => (
                        <tr key={i}>
                          <td>{new Date(gap.start).toLocaleTimeString()}</td>
                          <td>{new Date(gap.end).toLocaleTimeString()}</td>
                          <td>{fmt(gap.duration_min, 0)} min</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </>
        ) : <p className="empty">No risk profile available — BG or activity data missing.</p>}
      </section>

      {/* Extended Recovery Monitor */}
      <section className="card">
        <h2>Recovery Monitor</h2>
        {/* N-06: Nocturnal risk window end time */}
        {hasInsulin && riskProfile?.recovery?.risk_window_end_iso && (
          <div style={{ marginBottom: '0.7rem', display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
            <span style={{ fontSize: '0.8rem', fontWeight: 600, background: 'rgba(190,47,47,0.1)', color: '#be2f2f', borderRadius: '4px', padding: '0.2rem 0.5rem' }}>
              Elevated risk window closes {new Date(riskProfile.recovery.risk_window_end_iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}
              {' '}({new Date(riskProfile.recovery.risk_window_end_iso).toLocaleDateString([], { weekday: 'short', month: 'short', day: 'numeric' })})
            </span>
            <span style={{ fontSize: '0.78rem', color: 'var(--text-muted)' }}>Scott et al. 2021 · Zaharieva et al. 2020</span>
          </div>
        )}
        <p style={{ fontSize: '0.82rem', color: 'var(--text-muted)', marginBottom: '0.8rem' }}>
          {hasInsulin
            ? "Nocturnal hypo risk persists 6–12 h after prolonged aerobic exercise (Scott et al. 2021, Lancet D&E 9:304–17)."
            : "Plots glucose recovery patterns to monitor glycemic stability after the walk."}
        </p>
        {recoveryPhases.length > 0 ? (
          <>
            {hasInsulin && riskProfile?.recovery?.overnight_risk && riskProfile.recovery.overnight_risk !== 'low' && (
              <div style={{ marginBottom: '0.7rem', padding: '0.5rem 0.7rem', background: riskProfile.recovery.overnight_risk === 'confirmed' ? 'rgba(190,47,47,0.08)' : 'rgba(209,106,0,0.08)', borderRadius: '4px', borderLeft: `3px solid ${riskProfile.recovery.overnight_risk === 'confirmed' ? '#be2f2f' : '#d16a00'}` }}>
                <strong style={{ color: riskProfile.recovery.overnight_risk === 'confirmed' ? '#be2f2f' : '#d16a00' }}>
                  {riskProfile.recovery.overnight_risk === 'confirmed'
                    ? 'Hypo confirmed in post-walk recovery window'
                    : 'Elevated overnight hypo risk detected'}
                </strong>
              </div>
            )}
            <div className="trend-table-wrap">
              <table className="trend-table">
                <thead>
                  <tr>
                    <th>Window</th>
                    <th>Readings</th>
                    <th>Min BG</th>
                    <th>Mean BG</th>
                    {hasInsulin && <th>Hypos</th>}
                    <th>Slope / h</th>
                  </tr>
                </thead>
                <tbody>
                  {recoveryPhases.map((phase) => (
                    <tr key={phase.key} style={{ color: hasInsulin && phase.hypos > 0 ? '#be2f2f' : undefined }}>
                      <td>{phase.label}</td>
                      <td>{phase.count || '—'}</td>
                      <td>{phase.min_bg != null ? formatGlucose(phase.min_bg, glucoseUnit) : '—'}</td>
                      <td>{phase.mean_bg != null ? formatGlucose(phase.mean_bg, glucoseUnit) : '—'}</td>
                      {hasInsulin && <td>{phase.hypos > 0 ? <strong style={{ color: '#be2f2f' }}>{phase.hypos}</strong> : (phase.count ? '0' : '—')}</td>}
                      <td>{phase.slope_per_hour != null ? formatGlucoseSlope(phase.slope_per_hour, glucoseUnit) : '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        ) : <p className="empty">No post-walk BG data in telemetry export for this period.</p>}
      </section>

      {/* Next Activity Preparation */}
      {hasInsulin && (riskProfile?.nextActivity || riskProfile?.nextWalk) && (() => {
        const guide = riskProfile.nextActivity || riskProfile.nextWalk
        return (
        <section className="card">
          <h2>Next Activity Preparation ({modalityMeta.label})</h2>
          <p style={{ fontSize: '0.82rem', color: 'var(--text-muted)', marginBottom: '0.6rem' }}>
            Evidence-based retrospective notes tailored to <strong>{modalityMeta.label}</strong> exercise (Riddell et al. 2017 &amp; 2023 T1DEXI; Parent et al. 2024; Scott et al. 2021; Zaharieva et al. 2020).
          </p>
          {riskProfile.disclaimer && (
            <p style={{ fontSize: '0.78rem', color: 'var(--text-muted)', background: 'var(--surface-tint)', border: '1px solid var(--border)', borderRadius: 'var(--radius)', padding: '0.5rem 0.75rem', marginBottom: '1rem', display: 'flex', alignItems: 'flex-start', gap: '0.45rem' }}>
              <Info size={14} style={{ flexShrink: 0, marginTop: 2, color: 'var(--status-info)' }} />
              <span>{riskProfile.disclaimer}</span>
            </p>
          )}
          <div style={{ display: 'grid', gap: '1rem', gridTemplateColumns: 'repeat(auto-fit, minmax(260px, 1fr))' }}>
            <div style={{ padding: '0.9rem 1rem', background: 'rgba(31,138,91,0.06)', borderRadius: '6px', borderLeft: '3px solid #1f8a5b' }}>
              <h3 style={{ fontSize: '0.9rem', fontWeight: 700, marginBottom: '0.6rem', color: '#1f8a5b' }}>Before the activity</h3>
              <ul style={{ paddingLeft: '1.2rem', fontSize: '0.87rem', lineHeight: 1.65, margin: 0 }}>
                <li>Target BG <strong>{formatGlucose(guide.target_bg_range[0], glucoseUnit, false)}–{formatGlucose(guide.target_bg_range[1], glucoseUnit)}</strong> at activity start</li>
                {guide.basal_reduction_pct != null && (
                  <li>Reduce basal by <strong>{guide.basal_reduction_pct}%</strong> starting <strong>{guide.basal_timing_min} min</strong> before</li>
                )}
                {guide.bolus_reduction_pct != null && (
                  <li>If taking a pre-activity bolus, reduce by <strong>{guide.bolus_reduction_pct}%</strong> (intensity: <em style={{ textTransform: 'capitalize' }}>{guide.intensity}</em>)</li>
                )}
                <li>Prepare ~<strong>{guide.carbs_per_hour_g} g carbs/h</strong>{guide.total_carbs_g ? ` (~${guide.total_carbs_g} g total based on duration)` : ''}</li>
              </ul>
            </div>
            {(hasClosedLoop || hasPump) && guide.cl_temp_target_mmol && (
              <div style={{ padding: '0.9rem 1rem', background: 'rgba(8,114,184,0.06)', borderRadius: '6px', borderLeft: '3px solid #0872b8' }}>
                <h3 style={{ fontSize: '0.9rem', fontWeight: 700, marginBottom: '0.6rem', color: '#0872b8' }}>
                  Closed-loop / SmartGuard — temp target
                </h3>
                <ul style={{ paddingLeft: '1.2rem', fontSize: '0.87rem', lineHeight: 1.65, margin: 0 }}>
                  <li>
                    Raise CL target to{' '}
                    <strong>{guide.cl_temp_target_mmol} mmol/L ({guide.cl_temp_target_mgdl} mg/dL)</strong>{' '}
                    in closed-loop / SmartGuard settings
                  </li>
                  <li>Set <strong>{guide.cl_temp_start_min_before} min before</strong> starting activity</li>
                  <li>
                    Cancel when BG returns to your normal range (<strong>≤ {formatGlucose(guide.target_bg_range[1], glucoseUnit)}</strong>) after the activity
                  </li>
                </ul>
                <p style={{ fontSize: '0.75rem', color: 'var(--text-muted)', marginTop: '0.6rem', marginBottom: 0 }}>
                  Zaharieva et al. 2020 · Boom et al. 2021
                </p>
              </div>
            )}
            <div style={{ padding: '0.9rem 1rem', background: 'rgba(10,143,143,0.06)', borderRadius: '6px', borderLeft: '3px solid #0a8f8f' }}>
              <h3 style={{ fontSize: '0.9rem', fontWeight: 700, marginBottom: '0.6rem', color: '#0a8f8f' }}>After the activity</h3>
              <ul style={{ paddingLeft: '1.2rem', fontSize: '0.87rem', lineHeight: 1.65, margin: 0 }}>
                <li>Check BG immediately and every <strong>15 min</strong> for first hour</li>
                <li>
                  If BG &lt; {formatGlucose(8.0, glucoseUnit)}: take <strong>15–20 g fast carbs</strong>{' '}
                  <span style={{ fontWeight: 400 }}>(mixed glucose + fructose restores liver glycogen faster; Scott et al. 2021)</span>
                </li>
                {guide.recovery_bolus_reduction_pct != null && (
                  <li>Reduce bolus at first recovery meal by ~<strong>{guide.recovery_bolus_reduction_pct}%</strong></li>
                )}
                {guide.recovery_basal_reduction_h != null && (
                  <li>Consider reducing overnight basal by <strong>20%</strong> for <strong>{guide.recovery_basal_reduction_h} h</strong> post-activity</li>
                )}
                <li>
                  Bedtime recovery snack:{' '}
                  {guide.bedtime_recovery_carbs_g != null ? (
                    <><strong>~{guide.bedtime_recovery_carbs_g} g carbs</strong> ({guide.bedtime_recovery_formula}, {guide.weight_kg} kg)</>
                  ) : (
                    <><strong>{guide.bedtime_recovery_formula}</strong> (enter body weight in Settings for gram estimate)</>
                  )}
                </li>
                {guide.endurance_refuel_g_per_h && (
                  <li>Extended endurance refuelling: <strong>{guide.endurance_refuel_g_per_h}</strong></li>
                )}
                <li>Set CGM <strong>low alarm</strong> overnight</li>
              </ul>
            </div>
          </div>
        </section>
        )
      })()}

      {!hasInsulin && riskProfile?.nextActivity?.regimen_guidance && (
        <section className="card">
          <h2>Activity Glycemic Context ({modalityMeta.label})</h2>
          <p style={{ fontSize: '0.88rem', marginBottom: '0.5rem' }}>{riskProfile.nextActivity.regimen_guidance}</p>
          {riskProfile.disclaimer && (
            <p style={{ fontSize: '0.76rem', color: '#64748b', margin: 0 }}>ℹ️ {riskProfile.disclaimer}</p>
          )}
        </section>
      )}

        </>
      )}

      {data.files?.length > 0 && (
        <section className="card">
          <h2>Files</h2>
          <ul className="file-list">
            {data.files.map(f => (
              <li key={f}>
                <span className="file-icon">{f.endsWith('.fit') ? '🏃' : f.endsWith('.csv') ? '📊' : f.endsWith('.gpx') ? '🗺️' : '📄'}</span>
                {f}
              </li>
            ))}
          </ul>
        </section>
      )}


    </section>
  )
}
