import { useState, useEffect, useCallback, useMemo, useRef } from 'react'
import {
  Activity,
  AlertTriangle,
  ArrowUpRight,
  ChevronLeft,
  ChevronRight,
  Clock,
  Footprints,
  Link2,
  MapPin,
  Plus,
  RefreshCw,
  ShieldCheck,
  UtensilsCrossed,
} from 'lucide-react'
import {
  formatOrderPatternLabel,
  getModalityMeta,
  getSportMeta,
} from '../utils/activityTypes'
import {
  ComposedChart,
  Bar,
  Line,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  ReferenceArea,
  ReferenceLine,
  Cell,
} from 'recharts'
import {
  mmolToDisplay,
  mmolDeltaToDisplay,
  formatGlucose,
  formatGlucoseDelta,
} from '../utils/glucoseUnits'
import SportIcon from './SportIcon'
import SharePopover from './SharePopover'
import { useChartTheme } from '../context/ThemeContext'

const CATEGORY_COLORS = {
  walking: '#10b981',
  running: '#f59e0b',
  cycling: '#3b82f6',
  highly_active: '#ef4444',
  other: '#8b5cf6',
  sedentary: '#94a3b8',
  sleeping: '#64748b',
}

const CATEGORY_LABELS = {
  walking: 'Walking / Hiking',
  running: 'Running',
  cycling: 'Cycling',
  highly_active: 'Highly Active',
  other: 'Other Movement',
  sedentary: 'Sedentary',
  sleeping: 'Sleeping',
}

function todayIso() {
  return new Date().toISOString().slice(0, 10)
}

function shiftDateIso(dateStr, deltaDays) {
  const dt = new Date(`${dateStr}T12:00:00Z`)
  dt.setUTCDate(dt.getUTCDate() + deltaDays)
  return dt.toISOString().slice(0, 10)
}

export default function DailyAggregateView({
  apiFetch,
  userSettings,
  onSelectWalk,
  onOpenSettings,
  onGarminSessionExpired = null,
  shareToken = null,
  sharedInitialData = null,
  activeTab = null, // 'daily' | 'trends' when controlled by Lifestyle Mode sub-nav
  onTabChange = null,
  onOpenFoodLog = null,
}) {
  const chartTheme = useChartTheme()
  const [internalViewMode, setInternalViewMode] = useState(
    sharedInitialData?.share_type === 'range' ? 'range' : 'daily',
  )

  const viewMode = shareToken
    ? sharedInitialData?.share_type === 'range'
      ? 'range'
      : 'daily'
    : activeTab
      ? activeTab === 'trends'
        ? 'range'
        : 'daily'
      : internalViewMode

  const setViewMode = useCallback(
    (nextMode) => {
      if (onTabChange) {
        onTabChange(nextMode === 'range' ? 'trends' : 'daily')
      } else {
        setInternalViewMode(nextMode)
      }
    },
    [onTabChange],
  )

  const [selectedDate, setSelectedDate] = useState(
    sharedInitialData?.date || sharedInitialData?.end_date || todayIso(),
  )
  const [rangeDays, setRangeDays] = useState(7)
  const [dailyData, setDailyData] = useState(
    sharedInitialData?.share_type === 'daily' ? sharedInitialData : null,
  )
  const [rangeData, setRangeData] = useState(
    sharedInitialData?.share_type === 'range' ? sharedInitialData : null,
  )
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState(null)
  const [autoFetchingGarmin, setAutoFetchingGarmin] = useState(false)
  const [autoFetchCount, setAutoFetchCount] = useState(0)
  const [garminSessionExpired, setGarminSessionExpired] = useState(false)
  const [garminFetchWarning, setGarminFetchWarning] = useState(null)
  const latestFetchSeqRef = useRef(0)
  const onGarminSessionExpiredRef = useRef(onGarminSessionExpired)
  const notifiedSessionExpiredRef = useRef(false)

  useEffect(() => {
    onGarminSessionExpiredRef.current = onGarminSessionExpired
  }, [onGarminSessionExpired])

  const notifyGarminSessionExpired = useCallback(() => {
    setGarminSessionExpired(true)
    if (!notifiedSessionExpiredRef.current) {
      notifiedSessionExpiredRef.current = true
      onGarminSessionExpiredRef.current?.()
    }
  }, [])

  const effectiveSettings = useMemo(() => {
    return (
      dailyData?.user_settings ||
      rangeData?.user_settings ||
      userSettings ||
      dailyData?.regimen ||
      rangeData?.regimen ||
      {}
    )
  }, [dailyData, rangeData, userSettings])

  const unit = effectiveSettings?.glucose_unit || dailyData?.regimen?.glucose_unit || 'mmol/L'
  const userType = effectiveSettings?.user_type || dailyData?.regimen?.user_type || 'diabetic_closed_loop'
  const insulinType = effectiveSettings?.insulin_type || dailyData?.regimen?.insulin_type || 'ClosedLoopPump'
  const usesInsulin =
    insulinType !== 'None' &&
    !['diabetic_lifestyle', 'non_diabetic_cgm', 'non_diabetic'].includes(userType)
  const isClosedLoop =
    userType === 'diabetic_closed_loop' || insulinType === 'ClosedLoopPump'

  const targetLowDisplay = mmolToDisplay(
    dailyData?.regimen?.target_low_mmol ?? effectiveSettings?.target_low_mmol ?? 4.0,
    unit,
  )
  const targetHighDisplay = mmolToDisplay(
    dailyData?.regimen?.target_high_mmol ?? effectiveSettings?.target_high_mmol ?? 8.0,
    unit,
  )
  const hypoDisplay = mmolToDisplay(
    dailyData?.regimen?.hypo_threshold_mmol ?? effectiveSettings?.hypo_threshold_mmol ?? 3.9,
    unit,
  )

  const checkAndTriggerGarminAutoFetch = useCallback(
    async (syncStatus, isRangeView, targetDate, targetDays, requestSeq) => {
      if (shareToken || !apiFetch || !syncStatus) return
      if (!syncStatus.connected || !syncStatus.auto_fetch_enabled) return
      if (!syncStatus.missing_dates || syncStatus.missing_dates.length === 0) return

      setAutoFetchingGarmin(true)
      setAutoFetchCount(syncStatus.missing_dates.length)
      setGarminSessionExpired(false)
      setGarminFetchWarning(null)
      try {
        const res = await apiFetch('/api/garmin/auto-fetch', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ dates: syncStatus.missing_dates }),
        })
        if (requestSeq !== latestFetchSeqRef.current) return
        if (res.status === 401) {
          notifyGarminSessionExpired()
          return
        }
        if (res.status === 429) {
          setGarminFetchWarning(
            'Garmin Connect rate limit reached. Displaying local cached data; automatic sync will retry after cooldown.',
          )
          return
        }
        if (!res.ok) {
          const errPayload = await res.json().catch(() => ({}))
          setGarminFetchWarning(
            errPayload.detail ||
              'Garmin Connect is temporarily unavailable. Displaying local cached data.',
          )
          return
        }
        const fetchRes = await res.json().catch(() => ({}))
        if (requestSeq !== latestFetchSeqRef.current) return
        if (fetchRes.fetched_dates && fetchRes.fetched_dates.length > 0) {
          if (isRangeView) {
            const startDateStr = shiftDateIso(targetDate, -(targetDays - 1))
            const rRes = await apiFetch(
              `/api/daily/range?start_date=${encodeURIComponent(startDateStr)}&end_date=${encodeURIComponent(targetDate)}`,
            )
            const rPayload = await rRes.json().catch(() => ({}))
            if (rRes.ok && requestSeq === latestFetchSeqRef.current) setRangeData(rPayload)
          } else {
            const dRes = await apiFetch(`/api/daily/${encodeURIComponent(targetDate)}/analysis`)
            const dPayload = await dRes.json().catch(() => ({}))
            if (dRes.ok && requestSeq === latestFetchSeqRef.current) setDailyData(dPayload)
          }
        }
      } catch (err) {
        console.warn('Garmin auto-fetch error:', err)
        if (requestSeq === latestFetchSeqRef.current) {
          setGarminFetchWarning(
            'Could not reach Garmin Connect right now. Displaying local cached data.',
          )
        }
      } finally {
        if (requestSeq === latestFetchSeqRef.current) {
          setAutoFetchingGarmin(false)
          setAutoFetchCount(0)
        }
      }
    },
    [apiFetch, shareToken, notifyGarminSessionExpired],
  )

  const loadDailyData = useCallback(
    async (dateStr) => {
      if (shareToken || !apiFetch) return
      const reqSeq = ++latestFetchSeqRef.current
      setLoading(true)
      setError(null)
      setAutoFetchingGarmin(false)
      setGarminFetchWarning(null)
      try {
        const res = await apiFetch(`/api/daily/${encodeURIComponent(dateStr)}/analysis`)
        const payload = await res.json().catch(() => ({}))
        if (!res.ok) throw new Error(payload.detail || 'Failed to load daily correlation analysis')
        if (reqSeq !== latestFetchSeqRef.current) return
        setDailyData(payload)
        if (payload?.garmin_sync_status?.session_expired) {
          notifyGarminSessionExpired()
        } else {
          notifiedSessionExpiredRef.current = false
          setGarminSessionExpired(false)
          if (payload?.garmin_sync_status?.missing_dates?.length > 0) {
            checkAndTriggerGarminAutoFetch(payload.garmin_sync_status, false, dateStr, 1, reqSeq)
          }
        }
      } catch (err) {
        if (reqSeq === latestFetchSeqRef.current) {
          setError(err.message || 'Could not load daily analysis')
        }
      } finally {
        if (reqSeq === latestFetchSeqRef.current) {
          setLoading(false)
        }
      }
    },
    [apiFetch, shareToken, checkAndTriggerGarminAutoFetch, notifyGarminSessionExpired],
  )

  const loadRangeData = useCallback(
    async (endDateStr, daysCount) => {
      if (shareToken || !apiFetch) return
      const reqSeq = ++latestFetchSeqRef.current
      setLoading(true)
      setError(null)
      setAutoFetchingGarmin(false)
      setGarminFetchWarning(null)
      try {
        const startDateStr = shiftDateIso(endDateStr, -(daysCount - 1))
        const res = await apiFetch(
          `/api/daily/range?start_date=${encodeURIComponent(startDateStr)}&end_date=${encodeURIComponent(endDateStr)}`,
        )
        const payload = await res.json().catch(() => ({}))
        if (!res.ok) throw new Error(payload.detail || 'Failed to load multi-day summary')
        if (reqSeq !== latestFetchSeqRef.current) return
        setRangeData(payload)
        if (payload?.garmin_sync_status?.session_expired) {
          notifyGarminSessionExpired()
        } else {
          notifiedSessionExpiredRef.current = false
          setGarminSessionExpired(false)
          if (payload?.garmin_sync_status?.missing_dates?.length > 0) {
            checkAndTriggerGarminAutoFetch(payload.garmin_sync_status, true, endDateStr, daysCount, reqSeq)
          }
        }
      } catch (err) {
        if (reqSeq === latestFetchSeqRef.current) {
          setError(err.message || 'Could not load multi-day summary')
        }
      } finally {
        if (reqSeq === latestFetchSeqRef.current) {
          setLoading(false)
        }
      }
    },
    [apiFetch, shareToken, checkAndTriggerGarminAutoFetch, notifyGarminSessionExpired],
  )

  useEffect(() => {
    if (shareToken) return
    if (viewMode === 'daily') {
      loadDailyData(selectedDate)
    } else {
      loadRangeData(selectedDate, rangeDays)
    }
  }, [viewMode, selectedDate, rangeDays, loadDailyData, loadRangeData, shareToken])

  const chartEpochs = useMemo(() => {
    if (!dailyData?.epochs) return []
    return dailyData.epochs.map((ep) => ({
      ...ep,
      bg_display: mmolToDisplay(ep.avg_bg_mmol, unit),
      bg_delta_display: mmolDeltaToDisplay(ep.bg_delta_mmol, unit),
      fill: CATEGORY_COLORS[ep.activity_category] || '#94a3b8',
    }))
  }, [dailyData, unit])

  const foodEntries = useMemo(() => dailyData?.food_entries || [], [dailyData])

  const foodTotals = useMemo(() => {
    let carbs = 0
    let kcal = 0
    for (const item of foodEntries) {
      if (item.carbs_g != null) carbs += Number(item.carbs_g)
      if (item.calories_kcal != null) kcal += Number(item.calories_kcal)
    }
    return {
      carbs: Math.round(carbs * 10) / 10,
      kcal: Math.round(kcal),
    }
  }, [foodEntries])

  const foodMarkers = useMemo(() => {
    if (!foodEntries.length || !chartEpochs.length) return []
    const validTimes = new Set(chartEpochs.map((e) => e.local_time))
    return foodEntries
      .map((entry) => {
        const dt = new Date(entry.logged_at_utc)
        if (Number.isNaN(dt.getTime())) return null
        const offsetMins = Number(entry.tz_offset_mins || 0)
        const localMs = dt.getTime() + offsetMins * 60 * 1000
        const localDt = new Date(localMs)
        const hh = String(localDt.getUTCHours()).padStart(2, '0')
        const mm = String(Math.floor(localDt.getUTCMinutes() / 15) * 15).padStart(2, '0')
        const bucket = `${hh}:${mm}`
        if (!validTimes.has(bucket)) return null
        const shortLabel = entry.carbs_g != null ? `${Math.round(entry.carbs_g)}g` : entry.description.slice(0, 10)
        return { id: entry.id, bucket, label: shortLabel, entry }
      })
      .filter(Boolean)
  }, [foodEntries, chartEpochs])

  const foodBgResponseById = useMemo(() => {
    if (!foodEntries.length || !chartEpochs.length) return {}
    const bgByMinute = new Map()
    for (const ep of chartEpochs) {
      if (ep.bg_avg_mmol == null || !ep.local_time) continue
      const [hh, mm] = ep.local_time.split(':').map(Number)
      if (Number.isFinite(hh) && Number.isFinite(mm)) {
        bgByMinute.set(hh * 60 + mm, Number(ep.bg_avg_mmol))
      }
    }
    if (bgByMinute.size === 0) return {}

    const nearestBg = (targetMin) => {
      let best = null
      let bestDist = Infinity
      for (const [m, bg] of bgByMinute.entries()) {
        const dist = Math.abs(m - targetMin)
        if (dist < bestDist && dist <= 30) {
          bestDist = dist
          best = bg
        }
      }
      return best
    }

    const out = {}
    for (const entry of foodEntries) {
      const dt = new Date(entry.logged_at_utc)
      if (Number.isNaN(dt.getTime())) continue
      const offsetMins = Number(entry.tz_offset_mins || 0)
      const localDt = new Date(dt.getTime() + offsetMins * 60 * 1000)
      const baseMin = localDt.getUTCHours() * 60 + localDt.getUTCMinutes()
      const startBg = nearestBg(baseMin)
      const postBg = nearestBg(baseMin + 60)
      if (startBg != null && postBg != null) {
        out[entry.id] = Math.round((postBg - startBg) * 10) / 10
      }
    }
    return out
  }, [foodEntries, chartEpochs])

  const rangeChartDays = useMemo(() => {
    if (!rangeData?.days) return []
    return rangeData.days.map((d) => ({
      ...d,
      avg_bg_display: mmolToDisplay(d.avg_bg_mmol, unit),
    }))
  }, [rangeData, unit])

  const summary = dailyData?.summary || {}
  const agg = rangeData?.aggregate || {}
  const shareStartDate = viewMode === 'daily' ? selectedDate : shiftDateIso(selectedDate, -(rangeDays - 1))

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '1.15rem' }}>
      {/* Compact Lifestyle Context & Date Bar */}
      <section
        className="card"
        style={{
          display: 'flex',
          flexWrap: 'wrap',
          justifyContent: 'space-between',
          alignItems: 'center',
          gap: '0.85rem',
          padding: '0.85rem 1.15rem',
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem', flexWrap: 'wrap' }}>
          {shareToken ? (
            <span className="badge-pill" style={{ background: 'var(--mode-accent-soft)', color: 'var(--mode-accent)', borderColor: 'var(--mode-accent-border)' }}>
              <span>
                {viewMode === 'daily'
                  ? `Daily Timeline · ${dailyData?.date || selectedDate}`
                  : `Multi-Day Trends · ${rangeData?.start_date} → ${rangeData?.end_date}`}
              </span>
            </span>
          ) : (
            <div>
              <h2 style={{ margin: 0, fontSize: '0.96rem', textTransform: 'none', letterSpacing: '-0.01em', color: 'var(--text)' }}>
                {viewMode === 'daily' ? `24-Hour Timeline — ${selectedDate}` : `${rangeDays}-Day Living Trends`}
              </h2>
              <span className="hint mono-num">
                Display unit: {unit}
                {viewMode === 'range' && rangeData?.start_date ? ` · ${rangeData.start_date} → ${rangeData.end_date}` : ''}
              </span>
            </div>
          )}

          {autoFetchingGarmin && (
            <span
              className="badge-pill"
              style={{
                background: 'var(--status-info-bg)',
                color: 'var(--status-info)',
                borderColor: 'var(--status-info-border)',
              }}
            >
              <RefreshCw size={12} className="icon-spin" />
              <span>
                {autoFetchCount > 1
                  ? `Syncing Garmin history (${autoFetchCount}d)…`
                  : 'Syncing Garmin history…'}
              </span>
            </span>
          )}
        </div>

        {!shareToken && (
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.45rem', flexWrap: 'wrap' }}>
            {viewMode === 'range' && (
              <div className="filter-pills" style={{ marginRight: '0.25rem' }}>
                {[7, 14, 30].map((d) => (
                  <button
                    key={d}
                    type="button"
                    className={`filter-pill${rangeDays === d ? ' filter-pill--active' : ''}`}
                    onClick={() => setRangeDays(d)}
                  >
                    {d}d
                  </button>
                ))}
              </div>
            )}

            <button
              type="button"
              className="btn-icon"
              onClick={() => setSelectedDate((prev) => shiftDateIso(prev, -1))}
              title="Previous Day"
              aria-label="Previous Day"
            >
              <ChevronLeft size={16} />
            </button>

            <input
              type="date"
              className="ui-input mono-num"
              value={selectedDate}
              max={todayIso()}
              onChange={(e) => e.target.value && setSelectedDate(e.target.value)}
              style={{ padding: '0.36rem 0.6rem', fontSize: '0.84rem' }}
            />

            <button
              type="button"
              className="btn-icon"
              onClick={() => setSelectedDate((prev) => shiftDateIso(prev, 1))}
              disabled={selectedDate >= todayIso()}
              title="Next Day"
              aria-label="Next Day"
            >
              <ChevronRight size={16} />
            </button>

            <SharePopover
              apiFetch={apiFetch}
              shareType={viewMode}
              startDate={shareStartDate}
              endDate={selectedDate}
              label="Share"
            />
          </div>
        )}
      </section>

      {garminFetchWarning && !garminSessionExpired && !shareToken && (
        <div
          style={{
            padding: '0.7rem 1rem',
            background: 'var(--status-warn-bg)',
            border: '1px solid var(--status-warn-border)',
            borderRadius: 'var(--radius)',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
            gap: '0.75rem',
            fontSize: '0.84rem',
            color: 'var(--status-warn)',
          }}
        >
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: '0.45rem' }}>
            <AlertTriangle size={15} />
            <span>{garminFetchWarning}</span>
          </span>
          <button
            type="button"
            className="btn-secondary"
            style={{ padding: '0.2rem 0.55rem', fontSize: '0.76rem', whiteSpace: 'nowrap' }}
            onClick={() => setGarminFetchWarning(null)}
          >
            Dismiss
          </button>
        </div>
      )}

      {garminSessionExpired && !shareToken && (
        <div className="error-banner">
          <span style={{ display: 'inline-flex', alignItems: 'center', gap: '0.45rem' }}>
            <AlertTriangle size={15} />
            <span>Garmin Connect session expired. Reconnect in Settings to resume automatic historical syncing.</span>
          </span>
          {onOpenSettings && (
            <button
              type="button"
              className="btn-secondary"
              style={{ whiteSpace: 'nowrap' }}
              onClick={() => onOpenSettings('garmin')}
            >
              Reconnect Garmin
            </button>
          )}
        </div>
      )}

      {error && <div className="error-banner">{error}</div>}
      {loading && (
        <section className="card">
          <p className="empty" style={{ padding: '2rem' }}>
            Computing 15-minute movement &amp; glycemic correlation…
          </p>
        </section>
      )}

      {/* ==================== 24-HOUR DAILY TIMELINE ==================== */}
      {!loading && viewMode === 'daily' && dailyData && (
        <>
          {/* Hero KPI Strip */}
          <div className="kpi-strip">
            <div className="kpi-card kpi-card--accent">
              <span className="kpi-label">
                <Footprints size={13} /> Total Steps
              </span>
              <span className="kpi-value">{(summary.total_steps ?? 0).toLocaleString()}</span>
              <span className="kpi-sub">
                {summary.active_minutes ?? 0} active min{summary.resting_hr != null ? ` · RHR ${Math.round(summary.resting_hr)} bpm` : ''}
              </span>
            </div>

            <div className="kpi-card">
              <span className="kpi-label">
                <Activity size={13} /> Mean Glucose
              </span>
              <span className="kpi-value">
                {summary.avg_bg_mmol != null ? formatGlucose(summary.avg_bg_mmol, unit) : '—'}
              </span>
              <span className="kpi-sub">
                {summary.bg_cv_pct != null ? `CV ${summary.bg_cv_pct.toFixed(1)}%` : `Coverage ${(summary.sensor_coverage_pct ?? 0).toFixed(0)}%`}
              </span>
            </div>

            <div className="kpi-card">
              <span className="kpi-label">
                <ShieldCheck size={13} /> Time in Range
              </span>
              <span className="kpi-value" style={{ color: 'var(--status-ok)' }}>
                {summary.tir_pct != null ? `${summary.tir_pct.toFixed(1)}%` : '—'}
              </span>
              <span className="kpi-sub">
                Below: {summary.tbr_pct != null ? `${summary.tbr_pct.toFixed(1)}%` : '—'} · Hypos (≥15m): {summary.hypos_count ?? 0}
              </span>
            </div>

            <div className="kpi-card">
              <span className="kpi-label">
                <Clock size={13} /> {usesInsulin ? 'Insulin & Sensor' : 'Sensor Coverage'}
              </span>
              <span className="kpi-value">
                {usesInsulin ? `${(summary.bolus_total_units ?? 0).toFixed(1)} U` : `${(summary.sensor_coverage_pct ?? 0).toFixed(0)}%`}
              </span>
              <span className="kpi-sub">
                {summary.carb_total_grams > 0 ? `${Math.round(summary.carb_total_grams)}g carbs · ` : ''}
                Sensor {(summary.sensor_coverage_pct ?? 0).toFixed(0)}%
              </span>
            </div>
          </div>

          {/* Sensor Gaps Banner (>15m) */}
          {dailyData.sensor_gaps?.length > 0 && (
            <section
              className="card"
              style={{
                padding: '0.8rem 1.15rem',
                borderLeft: '4px solid var(--text-muted)',
                background: 'var(--surface-tint)',
              }}
            >
              <strong style={{ fontSize: '0.86rem', color: 'var(--text)' }}>
                CGM Sensor Gaps Detected ({dailyData.sensor_gaps.length} gap{dailyData.sensor_gaps.length > 1 ? 's' : ''} &gt;15 min):
              </strong>
              <span style={{ fontSize: '0.83rem', color: 'var(--text-muted)', marginLeft: '0.45rem' }}>
                {dailyData.sensor_gaps
                  .map((g) => `${g.start_utc.slice(11, 16)}–${g.end_utc.slice(11, 16)} UTC (${g.duration_mins}m)`)
                  .join(', ')}{' '}
                — excluded from glucose interpolation.
              </span>
            </section>
          )}

          {/* 15-Minute Epoch & Glucose Correlation Chart */}
          <section className="card">
            <h2>
              15-Minute Activity Epochs vs. Continuous Glucose ({unit}) {usesInsulin ? '& Active Insulin (IOB)' : ''}
            </h2>
            {chartEpochs.length === 0 && (!dailyData.cgm_series || dailyData.cgm_series.length === 0) ? (
              <p className="empty" style={{ padding: '2rem 1rem' }}>
                No 15-minute Garmin epochs or CGM telemetry recorded for {dailyData.date}. Use <strong>Sync</strong> or <strong>Import CGM CSV</strong> to populate this timeline.
              </p>
            ) : (
              <div style={{ width: '100%', height: 340 }}>
                <ResponsiveContainer>
                  <ComposedChart data={chartEpochs} margin={{ top: 10, right: 20, bottom: 10, left: 0 }}>
                    <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                    <XAxis dataKey="local_time" tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} />
                    <YAxis
                      yAxisId="bg"
                      orientation="left"
                      domain={['auto', 'auto']}
                      tick={{ fontSize: 11, fill: chartTheme.axis }}
                      stroke={chartTheme.grid}
                      label={{ value: `BG (${unit})`, angle: -90, position: 'insideLeft', fontSize: 11, fill: chartTheme.axis }}
                    />
                    <YAxis
                      yAxisId="steps"
                      orientation="right"
                      tick={{ fontSize: 11, fill: chartTheme.axis }}
                      stroke={chartTheme.grid}
                      label={{ value: 'Steps / 15m', angle: 90, position: 'insideRight', fontSize: 11, fill: chartTheme.axis }}
                    />
                    <Tooltip
                      contentStyle={{
                        backgroundColor: chartTheme.tooltipBg,
                        borderColor: chartTheme.tooltipBorder,
                        color: chartTheme.tooltipText,
                        borderRadius: 10,
                      }}
                      formatter={(val, name, props) => {
                        if (name === 'Avg BG') return [`${val} ${unit}`, name]
                        if (name === 'Steps (15m)') {
                          const cat = CATEGORY_LABELS[props?.payload?.activity_category] || props?.payload?.activity_category
                          return [`${val} steps (${cat})`, name]
                        }
                        if (name === 'IOB') return [`${val} U`, name]
                        return [val, name]
                      }}
                    />
                    {targetLowDisplay != null && targetHighDisplay != null && (
                      <ReferenceArea
                        yAxisId="bg"
                        y1={targetLowDisplay}
                        y2={targetHighDisplay}
                        fill={chartTheme.tirFill}
                        fillOpacity={1}
                      />
                    )}
                    {hypoDisplay != null && (
                      <ReferenceLine yAxisId="bg" y={hypoDisplay} stroke="#ef4444" strokeDasharray="4 4" />
                    )}
                    {foodMarkers.map((fm) => (
                      <ReferenceLine
                        key={`food-ref-${fm.id}`}
                        yAxisId="bg"
                        x={fm.bucket}
                        stroke="#f97316"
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
                    <Bar yAxisId="steps" dataKey="steps" name="Steps (15m)" opacity={0.55}>
                      {chartEpochs.map((entry, idx) => (
                        <Cell key={`cell-${idx}`} fill={entry.fill} />
                      ))}
                    </Bar>
                    <Line
                      yAxisId="bg"
                      type="monotone"
                      dataKey="bg_display"
                      name="Avg BG"
                      stroke="#3b82f6"
                      strokeWidth={2.5}
                      dot={{ r: 2 }}
                      connectNulls={false}
                    />
                    {usesInsulin && (
                      <Line
                        yAxisId="bg"
                        type="monotone"
                        dataKey="iob_units"
                        name="IOB"
                        stroke="#f59e0b"
                        strokeWidth={1.6}
                        strokeDasharray="3 3"
                        dot={false}
                      />
                    )}
                  </ComposedChart>
                </ResponsiveContainer>
              </div>
            )}
          </section>

          {/* Logged Food & Fueling Summary */}
          {(foodEntries.length > 0 || (!shareToken && onOpenFoodLog)) && (
            <section className="card">
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: '0.75rem', flexWrap: 'wrap', marginBottom: foodEntries.length > 0 ? '0.75rem' : 0 }}>
                <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
                  <UtensilsCrossed size={16} style={{ color: '#f97316' }} />
                  <h2 style={{ margin: 0 }}>Logged Food &amp; Fueling</h2>
                  {foodEntries.length > 0 && (
                    <span className="badge-pill mono-num">
                      {foodEntries.length} {foodEntries.length === 1 ? 'item' : 'items'}
                      {foodTotals.carbs > 0 ? ` · ${foodTotals.carbs}g carbs` : ''}
                      {foodTotals.kcal > 0 ? ` · ${foodTotals.kcal} kcal` : ''}
                    </span>
                  )}
                </div>
                {!shareToken && onOpenFoodLog && (
                  <button
                    type="button"
                    className="btn-secondary"
                    style={{ padding: '0.32rem 0.7rem', fontSize: '0.8rem' }}
                    onClick={onOpenFoodLog}
                  >
                    <Plus size={14} />
                    <span>Log Food</span>
                  </button>
                )}
              </div>
              {foodEntries.length === 0 ? (
                <p className="hint" style={{ margin: '0.35rem 0 0' }}>
                  No food entries logged for {dailyData.date}. Tap <strong>Log Food</strong> to record meals, snacks, or exercise fueling alongside your CGM trace.
                </p>
              ) : (
                <div className="food-entries-list">
                  {foodEntries.map((item) => {
                    const dt = new Date(item.logged_at_utc)
                    const timeStr = Number.isNaN(dt.getTime())
                      ? item.logged_at_utc.slice(11, 16)
                      : dt.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
                    return (
                      <div key={item.id} className="food-entry-row" style={{ padding: '0.6rem 0.8rem' }}>
                        <div className="food-entry-main">
                          <div className="food-entry-title-line">
                            <span className="mono-num food-entry-time">{timeStr}</span>
                            <strong className="food-entry-name">{item.description}</strong>
                            {item.meal_context && <span className="badge-pill">{item.meal_context.replace('_', ' ')}</span>}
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
                            {foodBgResponseById[item.id] != null && (
                              <span
                                className="mono-num badge-pill"
                                title="Glucose change ~60 minutes after logged time"
                                style={{
                                  fontSize: '0.72rem',
                                  color: foodBgResponseById[item.id] >= 0 ? 'var(--status-warn)' : 'var(--status-ok)',
                                }}
                              >
                                {formatGlucoseDelta(foodBgResponseById[item.id], unit)} @ 60m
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
              )}
            </section>
          )}

          {/* Activity Category Glycemic Breakdown Table */}
          <section className="card">
            <h2>Glycemic Response by Activity Category (with 1–2h Post-Activity Lag)</h2>
            {dailyData.activity_category_breakdown?.length > 0 ? (
              <div className="trend-table-wrap">
                <table className="trend-table">
                  <thead>
                    <tr>
                      <th>Category</th>
                      <th>Duration</th>
                      <th>Steps</th>
                      <th>Mean BG ({unit})</th>
                      <th>1h Post-Activity Δ</th>
                      <th>Time in Range</th>
                      <th>Hypos (During / 2h Post)</th>
                    </tr>
                  </thead>
                  <tbody>
                    {dailyData.activity_category_breakdown.map((row) => (
                      <tr key={row.category}>
                        <td style={{ fontWeight: 600 }}>
                          <span
                            style={{
                              display: 'inline-block',
                              width: 10,
                              height: 10,
                              borderRadius: '50%',
                              background: CATEGORY_COLORS[row.category] || '#94a3b8',
                              marginRight: '0.45rem',
                            }}
                          />
                          {CATEGORY_LABELS[row.category] || row.category}
                        </td>
                        <td className="mono-num">{row.duration_mins} min</td>
                        <td className="mono-num">{(row.steps ?? 0).toLocaleString()}</td>
                        <td className="mono-num">
                          {row.avg_bg_mmol != null ? formatGlucose(row.avg_bg_mmol, unit) : '—'}
                        </td>
                        <td className="mono-num">
                          {row.mean_bg_change_1h_post_mmol != null
                            ? formatGlucoseDelta(row.mean_bg_change_1h_post_mmol, unit)
                            : '—'}
                        </td>
                        <td className="mono-num">
                          {row.tir_pct != null ? `${row.tir_pct.toFixed(1)}%` : '—'}
                        </td>
                        <td className="mono-num">{row.hypo_events_during_or_2h_post ?? 0}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <p className="hint" style={{ margin: 0 }}>
                No categorized movement epochs recorded for this date.
              </p>
            )}
          </section>

          {/* Closed-Loop Automation Events */}
          {isClosedLoop && dailyData.therapy_events?.pump_states?.length > 0 && (
            <section className="card">
              <h2>Automated Pump / SmartGuard / Control-IQ Events</h2>
              <div className="metric-pills">
                {dailyData.therapy_events.pump_states.map((ps, idx) => (
                  <span key={idx} className="metric-pill">
                    <span className="metric-pill-label">{ps.timestamp_utc.slice(11, 16)} UTC</span>
                    <span className="metric-pill-value">{ps.state}</span>
                  </span>
                ))}
              </div>
            </section>
          )}

          {/* Paired Back-to-Back Sessions Callout */}
          {dailyData.paired_sessions?.length > 0 && (
            <section
              className="card"
              style={{
                borderLeft: '4px solid var(--status-purple)',
                background: 'var(--status-purple-bg)',
                borderColor: 'var(--status-purple-border)',
              }}
            >
              <h2 style={{ color: 'var(--status-purple)', display: 'flex', alignItems: 'center', gap: '0.4rem' }}>
                <Link2 size={14} />
                <span>Paired Exercise Sequence Detected</span>
              </h2>
              <div style={{ display: 'flex', flexDirection: 'column', gap: '0.55rem' }}>
                {dailyData.paired_sessions.map((pair, idx) => (
                  <div key={idx} style={{ fontSize: '0.86rem', color: 'var(--text)' }}>
                    <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap', marginBottom: '0.2rem' }}>
                      <span className="badge-pill badge-modality-resistance">
                        {formatOrderPatternLabel(pair.order_pattern)}
                      </span>
                      <span>
                        {pair.first_name} → {pair.second_name} ({pair.gap_minutes} min gap)
                      </span>
                      {pair.combined_bg_delta_mmol != null && (
                        <strong className="mono-num">
                          Combined BG Δ: {formatGlucoseDelta(pair.combined_bg_delta_mmol, unit)}
                        </strong>
                      )}
                    </div>
                    <p style={{ margin: 0, fontSize: '0.82rem', color: 'var(--text-secondary)' }}>
                      {pair.clinical_note}
                    </p>
                  </div>
                ))}
              </div>
            </section>
          )}

          {/* Linked Recorded Activities */}
          {dailyData.linked_walks?.length > 0 && (
            <section className="card">
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: '0.75rem', flexWrap: 'wrap', gap: '0.5rem' }}>
                <h2 style={{ margin: 0 }}>Linked Activities ({dailyData.linked_walks.length})</h2>
                <span className="hint" style={{ margin: 0 }}>
                  Steps deduplicated with 15-min Garmin wellness epochs
                </span>
              </div>
              <div style={{ display: 'flex', flexDirection: 'column', gap: '0.5rem' }}>
                {dailyData.linked_walks.map((w) => {
                  const sMeta = getSportMeta(w.sport_type)
                  const mMeta = getModalityMeta(w.modality)
                  return (
                    <div
                      key={w.id}
                      style={{
                        display: 'flex',
                        justifyContent: 'space-between',
                        alignItems: 'center',
                        padding: '0.65rem 0.9rem',
                        background: 'var(--surface-tint)',
                        border: '1px solid var(--border)',
                        borderRadius: 'var(--radius)',
                        gap: '0.6rem',
                        flexWrap: 'wrap',
                      }}
                    >
                      <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', flexWrap: 'wrap' }}>
                        <span className="badge-pill">
                          <SportIcon sportType={w.sport_type} size={13} />
                          <span>{sMeta.label}</span>
                        </span>
                        <span className={`badge-pill ${mMeta.badgeClass}`}>
                          {mMeta.shortLabel}
                        </span>
                        <strong style={{ color: 'var(--text)' }}>{w.name || 'Recorded Activity'}</strong>
                        {w.distance_km != null && Number(w.distance_km) > 0.05 && (
                          <span className="mono-num" style={{ fontSize: '0.83rem', color: 'var(--text-muted)' }}>
                            {Number(w.distance_km).toFixed(2)} km
                          </span>
                        )}
                        {w.tir_pct != null && (
                          <span className="mono-num" style={{ fontSize: '0.83rem', color: 'var(--text-muted)' }}>
                            TIR {Number(w.tir_pct).toFixed(0)}%
                          </span>
                        )}
                      </div>
                      {onSelectWalk && !shareToken && (
                        <button
                          type="button"
                          className="btn-secondary"
                          onClick={() => onSelectWalk(w.id)}
                        >
                          <span>Inspect Activity</span>
                          <ArrowUpRight size={14} />
                        </button>
                      )}
                    </div>
                  )
                })}
              </div>
            </section>
          )}
        </>
      )}

      {/* ==================== MULTI-DAY TRENDS VIEW ==================== */}
      {!loading && viewMode === 'range' && rangeData && (
        <>
          <div className="kpi-strip">
            <div className="kpi-card kpi-card--accent">
              <span className="kpi-label">
                <Footprints size={13} /> Avg Daily Steps
              </span>
              <span className="kpi-value">{(agg.avg_daily_steps ?? 0).toLocaleString()}</span>
              <span className="kpi-sub">Total {(agg.total_steps ?? 0).toLocaleString()} steps</span>
            </div>

            <div className="kpi-card">
              <span className="kpi-label">
                <ShieldCheck size={13} /> Overall TiR
              </span>
              <span className="kpi-value" style={{ color: 'var(--status-ok)' }}>
                {agg.tir_pct != null ? `${agg.tir_pct.toFixed(1)}%` : '—'}
              </span>
              <span className="kpi-sub">
                Active {agg.active_days_tir_pct != null ? `${agg.active_days_tir_pct.toFixed(0)}%` : '—'} vs Sedentary{' '}
                {agg.sedentary_days_tir_pct != null ? `${agg.sedentary_days_tir_pct.toFixed(0)}%` : '—'}
              </span>
            </div>

            <div className="kpi-card">
              <span className="kpi-label">
                <Activity size={13} /> Mean Glucose
              </span>
              <span className="kpi-value">
                {agg.avg_bg_mmol != null ? formatGlucose(agg.avg_bg_mmol, unit) : '—'}
              </span>
              <span className="kpi-sub">{rangeData.days_count}-day window average</span>
            </div>

            <div className="kpi-card">
              <span className="kpi-label">
                <Activity size={13} /> BG Δ / 1k Steps
              </span>
              <span className="kpi-value">
                {agg.bg_drop_per_1000_steps_mmol != null
                  ? formatGlucoseDelta(agg.bg_drop_per_1000_steps_mmol, unit)
                  : '—'}
              </span>
              <span className="kpi-sub">Active step glycemic sensitivity</span>
            </div>

            {(agg.days_with_food_count ?? 0) > 0 && (
              <div className="kpi-card">
                <span className="kpi-label">
                  <UtensilsCrossed size={13} style={{ color: '#f97316' }} /> Logged Carbs
                </span>
                <span className="kpi-value">
                  {agg.avg_daily_carbs_g != null ? `${agg.avg_daily_carbs_g.toFixed(0)}g` : '—'}
                </span>
                <span className="kpi-sub">
                  Avg/logged day · {agg.total_logged_carbs_g ?? 0}g across {agg.days_with_food_count}d
                </span>
              </div>
            )}
          </div>

          <section className="card">
            <h2>Daily Steps vs. Time in Range (%)</h2>
            <div style={{ width: '100%', height: 290 }}>
              <ResponsiveContainer>
                <ComposedChart data={rangeChartDays} margin={{ top: 10, right: 20, bottom: 10, left: 0 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke={chartTheme.grid} />
                  <XAxis dataKey="date" tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} />
                  <YAxis yAxisId="tir" orientation="left" domain={[0, 100]} tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} />
                  <YAxis yAxisId="steps" orientation="right" tick={{ fontSize: 11, fill: chartTheme.axis }} stroke={chartTheme.grid} />
                  <Tooltip
                    contentStyle={{
                      backgroundColor: chartTheme.tooltipBg,
                      borderColor: chartTheme.tooltipBorder,
                      color: chartTheme.tooltipText,
                      borderRadius: 10,
                    }}
                  />
                  <Bar yAxisId="steps" dataKey="total_steps" name="Daily Steps" fill="#10b981" opacity={0.5} />
                  <Line yAxisId="tir" type="monotone" dataKey="tir_pct" name="Time in Range (%)" stroke="#6366f1" strokeWidth={2.5} />
                </ComposedChart>
              </ResponsiveContainer>
            </div>
          </section>

          <section className="card">
            <h2>Daily Breakdown</h2>
            <div className="trend-table-wrap">
              <table className="trend-table">
                <thead>
                  <tr>
                    <th>Date</th>
                    <th>Steps</th>
                    <th>Active Mins</th>
                    <th>Mean BG ({unit})</th>
                    <th>TIR (%)</th>
                    <th>Hypos</th>
                    <th>Carbs (g)</th>
                    <th>Activities</th>
                  </tr>
                </thead>
                <tbody>
                  {rangeData.days?.map((d) => (
                    <tr
                      key={d.date}
                      style={{ cursor: shareToken ? 'default' : 'pointer' }}
                      onClick={() => {
                        if (!shareToken) {
                          setSelectedDate(d.date)
                          setViewMode('daily')
                        }
                      }}
                    >
                      <td className="mono-num" style={{ fontWeight: 600 }}>{d.date}</td>
                      <td className="mono-num">{(d.total_steps ?? 0).toLocaleString()}</td>
                      <td className="mono-num">{d.active_minutes ?? 0} m</td>
                      <td className="mono-num">
                        {d.avg_bg_mmol != null ? formatGlucose(d.avg_bg_mmol, unit) : '—'}
                      </td>
                      <td className="mono-num">
                        {d.tir_pct != null ? `${d.tir_pct.toFixed(1)}%` : '—'}
                      </td>
                      <td className="mono-num">{d.hypos_count ?? 0}</td>
                      <td className="mono-num">
                        {d.logged_food_count > 0 ? `${Math.round(d.logged_carbs_g ?? 0)}g` : '—'}
                      </td>
                      <td className="mono-num">{d.linked_walks_count ?? 0}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        </>
      )}
    </div>
  )
}
