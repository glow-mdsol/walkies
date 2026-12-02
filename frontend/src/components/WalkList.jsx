import { useMemo, useState } from 'react'
import { formatGlucoseDelta } from '../utils/glucoseUnits'
import {
  formatCadence,
  formatPaceMinKm,
  formatPowerW,
  getModalityMeta,
  getSportMeta,
} from '../utils/activityTypes'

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
  const m = walk.metrics
  const sportMeta = getSportMeta(walk.sport_type)
  const modalityMeta = getModalityMeta(walk.modality)
  const isIndoor = Boolean(walk.is_indoor)

  const handleDelete = async () => {
    if (!confirm(`Delete activity ${walk.name || walk.date} and all its files?`)) return
    const res = await apiFetch(`/api/activities/${encodeURIComponent(walk.id)}`, { method: 'DELETE' })
    if (res.ok) onDeleted()
  }

  const rating = walk.rating || 3
  const showDistance = m && m.distance_km != null && Number(m.distance_km) > 0.05
  const showPace = m && walk.sport_type === 'running' && m.avg_pace_min_km != null
  const showPower = m && m.avg_power_w != null && Number(m.avg_power_w) > 0
  const showCadence = m && m.avg_cadence != null && Number(m.avg_cadence) > 0 && sportMeta.cadenceUnit

  return (
    <article className="walk-card">
      <div className="walk-header">
        <div className="walk-title">
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.45rem', flexWrap: 'wrap' }}>
            <span
              style={{
                display: 'inline-flex',
                alignItems: 'center',
                gap: '0.25rem',
                fontSize: '0.75rem',
                fontWeight: 600,
                padding: '0.15rem 0.5rem',
                borderRadius: '999px',
                background: '#f1f5f9',
                border: '1px solid #cbd5e1',
                color: '#1e293b',
              }}
            >
              <span>{sportMeta.icon}</span>
              <span>{sportMeta.label}</span>
            </span>
            <span
              style={{
                fontSize: '0.72rem',
                fontWeight: 600,
                padding: '0.15rem 0.5rem',
                borderRadius: '999px',
                background: modalityMeta.bg,
                border: `1px solid ${modalityMeta.border}`,
                color: modalityMeta.color,
              }}
              title={modalityMeta.description}
            >
              {modalityMeta.shortLabel}
              {walk.modality_source === 'override' ? ' ✎' : ''}
            </span>
            {isIndoor && (
              <span
                style={{
                  fontSize: '0.7rem',
                  fontWeight: 600,
                  padding: '0.12rem 0.45rem',
                  borderRadius: '999px',
                  background: '#f8fafc',
                  border: '1px solid #cbd5e1',
                  color: '#475569',
                }}
              >
                Indoor
              </span>
            )}
          </div>
          {walk.name && <h3 style={{ marginTop: '0.25rem' }}>{walk.name}</h3>}
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem' }}>
            <span className={walk.name ? 'walk-date-sub' : 'walk-date-main'}>{walk.date}</span>
            <span style={{ fontSize: '0.9rem', color: '#ffd700' }} title={`Rated ${rating}/5`}>
              {'★'.repeat(rating)}{'☆'.repeat(5 - rating)}
            </span>
          </div>
        </div>
        <div className="walk-actions">
          <button className="btn-secondary" onClick={() => onView(walk.id)}>View analysis</button>
          <button className="btn-danger" onClick={handleDelete}>Delete</button>
        </div>
      </div>
      {m ? (
        <div className="metric-pills">
          {showDistance && <MetricPill label="Distance" value={fmt(m.distance_km, 1, ' km')} />}
          <MetricPill label="Duration" value={fmtDuration(m.duration_h)} />
          {showPace && <MetricPill label="Pace" value={formatPaceMinKm(m.avg_pace_min_km)} />}
          {showPower && <MetricPill label="Avg Power" value={formatPowerW(m.avg_power_w)} />}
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

export default function WalkList({ walks, onDeleted, onView, apiFetch, glucoseUnit = 'mmol/L' }) {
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
    return walks.filter((w) => {
      const sp = (w.sport_type || 'walking').toLowerCase()
      const mod = (w.modality || 'aerobic').toLowerCase()
      if (sportFilter !== 'all' && sp !== sportFilter) return false
      if (modalityFilter !== 'all' && mod !== modalityFilter) return false
      return true
    })
  }, [walks, sportFilter, modalityFilter])

  if (!walks.length) {
    return <p className="empty">No activities yet — upload a FIT file or sync Garmin to get started.</p>
  }

  const chipStyle = (active) => ({
    padding: '0.28rem 0.65rem',
    borderRadius: '999px',
    fontSize: '0.78rem',
    fontWeight: active ? 600 : 500,
    border: active ? '1px solid var(--primary)' : '1px solid var(--border)',
    background: active ? 'var(--primary)' : 'var(--surface)',
    color: active ? '#fff' : 'var(--text)',
    cursor: 'pointer',
  })

  return (
    <section className="walk-list">
      <div
        className="card"
        style={{
          padding: '0.75rem 1rem',
          marginBottom: '0.75rem',
          display: 'flex',
          flexDirection: 'column',
          gap: '0.5rem',
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.4rem', flexWrap: 'wrap' }}>
          <span style={{ fontSize: '0.75rem', fontWeight: 600, color: 'var(--text-muted)', marginRight: '0.25rem' }}>
            Sport:
          </span>
          <button type="button" style={chipStyle(sportFilter === 'all')} onClick={() => setSportFilter('all')}>
            All Sports ({walks.length})
          </button>
          {availableSports.map(([sp, count]) => {
            const meta = getSportMeta(sp)
            return (
              <button
                key={sp}
                type="button"
                style={chipStyle(sportFilter === sp)}
                onClick={() => setSportFilter(sp)}
              >
                {meta.icon} {meta.label} ({count})
              </button>
            )
          })}
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.4rem', flexWrap: 'wrap' }}>
          <span style={{ fontSize: '0.75rem', fontWeight: 600, color: 'var(--text-muted)', marginRight: '0.25rem' }}>
            Modality:
          </span>
          {[
            ['all', 'All Modalities'],
            ['aerobic', 'Aerobic'],
            ['interval', 'Interval / HIIT'],
            ['resistance', 'Resistance'],
            ['mixed', 'Mixed'],
          ].map(([key, label]) => (
            <button
              key={key}
              type="button"
              style={chipStyle(modalityFilter === key)}
              onClick={() => setModalityFilter(key)}
            >
              {label}
            </button>
          ))}
        </div>
      </div>

      {filtered.length === 0 ? (
        <p className="empty">No activities match the selected sport/modality filters.</p>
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
