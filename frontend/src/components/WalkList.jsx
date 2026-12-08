import { useMemo, useState } from 'react'
import {
  Activity,
  ArrowUpRight,
  Clock,
  Dumbbell,
  MapPin,
  Pencil,
  Plus,
  Search,
  Star,
  Trash2,
} from 'lucide-react'
import { formatGlucoseDelta } from '../utils/glucoseUnits'
import {
  formatCadence,
  formatPaceMinKm,
  formatPowerW,
  getModalityMeta,
  getSportMeta,
} from '../utils/activityTypes'
import SportIcon from './SportIcon'
import { useConfirm } from '../context/ConfirmContext'
import { useToast } from '../context/ToastContext'

function fmt(v, d = 1, s = '') {
  if (v == null || Number.isNaN(v)) return null
  return `${Number(v).toFixed(d)}${s}`
}

function fmtDuration(h) {
  if (h == null) return null
  const hours = Math.floor(h)
  const mins = Math.round((h - hours) * 60)
  return hours > 0 ? `${hours}h ${mins}m` : `${mins}m`
}

function MetricPill({ label, value }) {
  if (value == null || value === '—') return null
  return (
    <span className="metric-pill">
      <span className="metric-pill-label">{label}</span>
      <span className="metric-pill-value">{value}</span>
    </span>
  )
}

function ActivityCard({ walk, onDeleted, onView, apiFetch, glucoseUnit = 'mmol/L' }) {
  const confirm = useConfirm()
  const toast = useToast()
  const m = walk.metrics
  const sportMeta = getSportMeta(walk.sport_type)
  const modalityMeta = getModalityMeta(walk.modality)
  const isIndoor = Boolean(walk.is_indoor)

  const handleDelete = async (e) => {
    e.stopPropagation()
    const ok = await confirm({
      title: 'Delete activity?',
      description: `Permanently delete "${walk.name || walk.date}" and all associated FIT, GPX, and CSV files?`,
      confirmLabel: 'Delete Activity',
      tone: 'danger',
    })
    if (!ok) return
    try {
      const res = await apiFetch(`/api/activities/${encodeURIComponent(walk.id)}`, { method: 'DELETE' })
      if (!res.ok) throw new Error('Failed to delete activity')
      toast.success('Activity deleted', walk.name || walk.date)
      onDeleted()
    } catch (err) {
      toast.error('Delete failed', err.message)
    }
  }

  const rating = walk.rating || 3
  const showDistance = m && m.distance_km != null && Number(m.distance_km) > 0.05
  const showPace = m && walk.sport_type === 'running' && m.avg_pace_min_km != null
  const showPower = m && m.avg_power_w != null && Number(m.avg_power_w) > 0
  const showCadence = m && m.avg_cadence != null && Number(m.avg_cadence) > 0 && sportMeta.cadenceUnit

  return (
    <article className="walk-card" style={{ cursor: 'pointer' }} onClick={() => onView(walk.id)}>
      <div className="walk-header">
        <div className="walk-title">
          <div className="walk-title-row">
            <span className="sport-icon-badge" title={sportMeta.label}>
              <SportIcon sportType={walk.sport_type} size={16} />
            </span>

            <div style={{ display: 'flex', flexDirection: 'column', gap: '0.15rem', minWidth: 0 }}>
              <div style={{ display: 'flex', alignItems: 'center', gap: '0.45rem', flexWrap: 'wrap' }}>
                <h3 style={{ margin: 0 }}>{walk.name || `${sportMeta.label} — ${walk.date}`}</h3>
                <span className="badge-pill">{sportMeta.label}</span>
                <span className={`badge-pill ${modalityMeta.badgeClass}`} title={modalityMeta.description}>
                  <span>{modalityMeta.shortLabel}</span>
                  {walk.modality_source === 'override' && <Pencil size={10} />}
                </span>
                {isIndoor && <span className="badge-pill">Indoor</span>}
              </div>

              <div style={{ display: 'flex', alignItems: 'center', gap: '0.6rem', flexWrap: 'wrap' }}>
                <span className="walk-date-sub mono-num">{walk.date}</span>
                <span
                  style={{ display: 'inline-flex', alignItems: 'center', gap: 2, color: 'var(--status-warn)' }}
                  title={`Rated ${rating}/5`}
                  aria-label={`Rated ${rating} out of 5`}
                >
                  {[1, 2, 3, 4, 5].map((star) => (
                    <Star
                      key={star}
                      size={12}
                      fill={star <= rating ? 'currentColor' : 'none'}
                      strokeWidth={1.8}
                      style={{ opacity: star <= rating ? 1 : 0.35 }}
                    />
                  ))}
                </span>
              </div>
            </div>
          </div>
        </div>

        <div className="walk-actions">
          <button
            type="button"
            className="btn-secondary"
            onClick={(e) => {
              e.stopPropagation()
              onView(walk.id)
            }}
          >
            <span>Analyze</span>
            <ArrowUpRight size={14} />
          </button>
          <button
            type="button"
            className="btn-danger"
            onClick={handleDelete}
            aria-label={`Delete ${walk.name || walk.date}`}
            title="Delete activity"
          >
            <Trash2 size={14} />
          </button>
        </div>
      </div>

      {m ? (
        <div className="metric-pills">
          {showDistance && <MetricPill label="Distance" value={fmt(m.distance_km, 1, ' km')} />}
          <MetricPill label="Duration" value={fmtDuration(m.duration_h)} />
          {showPace && <MetricPill label="Pace" value={formatPaceMinKm(m.avg_pace_min_km)} />}
          {showPower && <MetricPill label="Power" value={formatPowerW(m.avg_power_w)} />}
          {showCadence && <MetricPill label="Cadence" value={formatCadence(m.avg_cadence, sportMeta.cadenceUnit)} />}
          <MetricPill label="Avg HR" value={fmt(m.avg_hr, 0, ' bpm')} />
          <MetricPill label="BG Δ" value={formatGlucoseDelta(m.bg_delta, glucoseUnit)} />
          <MetricPill label="TiR" value={fmt(m.tir_pct, 0, '%')} />
        </div>
      ) : (
        <p className="metric-pills-empty">Analytics computing…</p>
      )}
    </article>
  )
}

export default function WalkList({
  walks,
  onDeleted,
  onView,
  apiFetch,
  glucoseUnit = 'mmol/L',
  onAddActivity,
}) {
  const [searchQuery, setSearchQuery] = useState('')
  const [sportFilter, setSportFilter] = useState('all')
  const [modalityFilter, setModalityFilter] = useState('all')

  const availableSports = useMemo(() => {
    const counts = new Map()
    for (const w of walks) {
      const sp = (w.sport_type || 'walking').toLowerCase()
      counts.set(sp, (counts.get(sp) || 0) + 1)
    }
    return Array.from(counts.entries()).sort((a, b) => b[1] - a[1])
  }, [walks])

  const filtered = useMemo(() => {
    const q = searchQuery.trim().toLowerCase()
    return walks.filter((w) => {
      const sp = (w.sport_type || 'walking').toLowerCase()
      const mod = (w.modality || 'aerobic').toLowerCase()
      if (sportFilter !== 'all' && sp !== sportFilter) return false
      if (modalityFilter !== 'all' && mod !== modalityFilter) return false
      if (q) {
        const hay = `${w.name || ''} ${w.date || ''} ${getSportMeta(sp).label} ${getModalityMeta(mod).label}`.toLowerCase()
        if (!hay.includes(q)) return false
      }
      return true
    })
  }, [walks, sportFilter, modalityFilter, searchQuery])

  const summaryKpis = useMemo(() => {
    const totalDist = filtered.reduce((acc, w) => acc + (Number(w.metrics?.distance_km) || 0), 0)
    const totalHours = filtered.reduce((acc, w) => acc + (Number(w.metrics?.duration_h) || 0), 0)
    const tirValues = filtered.map((w) => w.metrics?.tir_pct).filter((v) => v != null && !Number.isNaN(Number(v)))
    const avgTir = tirValues.length ? tirValues.reduce((a, b) => a + Number(b), 0) / tirValues.length : null
    const bgDeltas = filtered.map((w) => w.metrics?.bg_delta).filter((v) => v != null && !Number.isNaN(Number(v)))
    const avgBgDelta = bgDeltas.length ? bgDeltas.reduce((a, b) => a + Number(b), 0) / bgDeltas.length : null
    return {
      count: filtered.length,
      totalDist,
      totalHours,
      avgTir,
      avgBgDelta,
    }
  }, [filtered])

  if (!walks.length) {
    return (
      <section className="card" style={{ textAlign: 'center', padding: '3rem 1.5rem' }}>
        <div
          style={{
            width: 48,
            height: 48,
            borderRadius: 14,
            background: 'var(--mode-accent-soft)',
            color: 'var(--mode-accent)',
            display: 'inline-flex',
            alignItems: 'center',
            justifyContent: 'center',
            marginBottom: '0.85rem',
          }}
        >
          <Dumbbell size={24} />
        </div>
        <h3 style={{ fontSize: '1.08rem', fontWeight: 700, color: 'var(--text)', marginBottom: '0.4rem' }}>
          No Recorded Activities Yet
        </h3>
        <p className="hint" style={{ maxWidth: 420, margin: '0 auto 1.25rem', fontSize: '0.86rem' }}>
          Upload a Garmin FIT workout or import directly from Garmin Connect to analyze heart rate reserve, glucose trends, and effort.
        </p>
        {onAddActivity && (
          <button type="button" className="btn-primary" style={{ margin: '0 auto' }} onClick={onAddActivity}>
            <Plus size={15} />
            <span>Add First Activity</span>
          </button>
        )}
      </section>
    )
  }

  return (
    <section className="walk-list">
      {/* Exercise Summary KPI Strip */}
      <div className="kpi-strip">
        <div className="kpi-card kpi-card--accent">
          <span className="kpi-label">
            <Dumbbell size={13} /> Activities
          </span>
          <span className="kpi-value">{summaryKpis.count}</span>
          <span className="kpi-sub">
            {summaryKpis.count === walks.length ? 'Total recorded' : `Filtered of ${walks.length}`}
          </span>
        </div>

        <div className="kpi-card">
          <span className="kpi-label">
            <MapPin size={13} /> Total Distance
          </span>
          <span className="kpi-value">{summaryKpis.totalDist.toFixed(1)} km</span>
          <span className="kpi-sub">GPS &amp; tracked distance</span>
        </div>

        <div className="kpi-card">
          <span className="kpi-label">
            <Clock size={13} /> Active Time
          </span>
          <span className="kpi-value">{summaryKpis.totalHours.toFixed(1)} h</span>
          <span className="kpi-sub">Cumulative workout duration</span>
        </div>

        <div className="kpi-card">
          <span className="kpi-label">
            <Activity size={13} /> Mean Exercise TiR
          </span>
          <span className="kpi-value">
            {summaryKpis.avgTir != null ? `${Math.round(summaryKpis.avgTir)}%` : '—'}
          </span>
          <span className="kpi-sub">
            Avg BG Δ: {summaryKpis.avgBgDelta != null ? formatGlucoseDelta(summaryKpis.avgBgDelta, glucoseUnit) : '—'}
          </span>
        </div>
      </div>

      {/* Search + Sport & Modality Filters */}
      <div className="filter-toolbar">
        <div className="search-input-wrap">
          <Search size={15} />
          <input
            type="text"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
            placeholder="Search activity, date, or sport…"
            aria-label="Search activities"
          />
        </div>

        <div style={{ display: 'flex', flexWrap: 'wrap', gap: '0.5rem', alignItems: 'center' }}>
          <select
            className="ui-select"
            value={sportFilter}
            onChange={(e) => setSportFilter(e.target.value)}
            aria-label="Filter by sport"
            style={{ padding: '0.36rem 0.65rem', fontSize: '0.8rem' }}
          >
            <option value="all">All Sports ({walks.length})</option>
            {availableSports.map(([sp, count]) => (
              <option key={sp} value={sp}>
                {getSportMeta(sp).label} ({count})
              </option>
            ))}
          </select>

          <div className="filter-pills" role="group" aria-label="Filter by modality">
            {[
              ['all', 'All'],
              ['aerobic', 'Aerobic'],
              ['interval', 'Interval'],
              ['resistance', 'Resistance'],
              ['mixed', 'Mixed'],
            ].map(([key, label]) => (
              <button
                key={key}
                type="button"
                className={`filter-pill${modalityFilter === key ? ' filter-pill--active' : ''}`}
                onClick={() => setModalityFilter(key)}
              >
                {label}
              </button>
            ))}
          </div>
        </div>
      </div>

      {filtered.length === 0 ? (
        <div className="card">
          <p className="empty" style={{ padding: '1.5rem' }}>
            No activities match your current search or filter criteria.
          </p>
        </div>
      ) : (
        filtered.map((w) => (
          <ActivityCard
            key={w.id}
            walk={w}
            onDeleted={onDeleted}
            onView={onView}
            apiFetch={apiFetch}
            glucoseUnit={glucoseUnit}
          />
        ))
      )}
    </section>
  )
}
