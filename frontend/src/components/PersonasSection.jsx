import { useState } from 'react'
import {
  Activity,
  ChevronDown,
  ChevronUp,
  Cpu,
  Footprints,
  HeartHandshake,
  Stethoscope,
  Syringe,
} from 'lucide-react'

const STATUS = {
  full: {
    label: 'Fully supported',
    bg: 'var(--status-ok-bg)',
    color: 'var(--status-ok)',
    border: 'var(--status-ok-border)',
  },
  partial: {
    label: 'Supported',
    bg: 'var(--status-info-bg)',
    color: 'var(--status-info)',
    border: 'var(--status-info-border)',
  },
  planned: {
    label: 'Growing',
    bg: 'var(--status-warn-bg)',
    color: 'var(--status-warn)',
    border: 'var(--status-warn-border)',
  },
}

const PRIMARY_PERSONAS = [
  {
    id: 'pump',
    status: 'full',
    Icon: Cpu,
    role: 'Diabetic — Pump / Closed-Loop AID',
    quote:
      '"I want to see how my closed-loop pump behaves during hills, runs, and strength training, and whether SmartGuard or Control-IQ prevents late hypos."',
    needs: [
      'Overlay SmartGuard / auto-suspend events on glucose + HR charts',
      'IOB estimation, %HRR intensity zones, and exercise hypo risk alerts',
      '24-hour lifestyle epochs and overnight windows for delayed glycemic lag',
    ],
  },
  {
    id: 'mdi',
    status: 'full',
    Icon: Syringe,
    role: 'Diabetic — Basal / Bolus (MDI)',
    quote:
      '"I wear a CGM without a pump. I need to see how pre-workout boluses and everyday walking steps drive glucose drop rates."',
    needs: [
      'Dexcom Share / Clarity & multi-provider CGM ingestion aligned to sessions',
      'Configurable rapid-acting insulin decay profiles (NovoRapid, Fiasp, Humalog)',
      'Post-workout recovery carb guidance tailored to modality and body weight',
    ],
  },
  {
    id: 'cgm',
    status: 'partial',
    Icon: Activity,
    role: 'Non-Diabetic — Metabolic & CGM Athlete',
    quote:
      '"I track endurance and interval sessions with a CGM to understand fueling stability, heart rate drift, and 24-hour movement recovery."',
    needs: [
      'Multi-sport FIT telemetry across walking, running, cycling, HIIT & indoor sessions',
      'Glucose stability across intensity zones without pump-only clutter',
      '15-minute intraday step & activity correlation over multi-day trends',
    ],
  },
  {
    id: 'trad',
    status: 'partial',
    Icon: Footprints,
    role: 'Garmin Multi-Sport Athlete',
    quote:
      '"I want clean GPS route comparisons, personalized %HRR zones, HR decoupling, and indoor workout analysis in one fast dashboard."',
    needs: [
      'Heart rate reserve (%HRR), pace, power, and elevation analytics',
      'Interactive GPS map colored by HR zone + recurring Route Compare',
      'Automatic indoor non-GPS time-axis fallback for gym & treadmill sessions',
    ],
  },
]

const SECONDARY_PERSONAS = [
  {
    id: 'hcp',
    Icon: Stethoscope,
    role: 'Healthcare Provider / Endocrinologist',
    quote:
      '"I want consolidated, context-rich exercise and 24-hour TIR reports during clinic visits to refine basal and exercise settings."',
    needs: [
      'ATTD-aligned Time In Range, hypo/hyper events, and modality breakdowns',
      'Read-only shareable links — zero account or login required',
    ],
  },
  {
    id: 'carer',
    Icon: HeartHandshake,
    role: 'Caregiver / Partner',
    quote:
      '"I want peace of mind during solo workouts and clear visibility into overnight hypoglycemia risk."',
    needs: [
      'Mobile-friendly read-only share links with Light & Dark themes',
      'Nocturnal hypo risk summary and bedtime recovery guidance',
    ],
  },
]

function StatusPill({ status }) {
  const s = STATUS[status]
  if (!s) return null
  return (
    <span
      style={{
        display: 'inline-block',
        fontSize: '0.68rem',
        fontWeight: 700,
        letterSpacing: '0.04em',
        textTransform: 'uppercase',
        padding: '0.18rem 0.55rem',
        borderRadius: '999px',
        background: s.bg,
        color: s.color,
        border: `1px solid ${s.border}`,
        whiteSpace: 'nowrap',
        flexShrink: 0,
      }}
    >
      {s.label}
    </span>
  )
}

function PersonaCard({ persona, secondary = false }) {
  const { Icon } = persona
  return (
    <div
      style={{
        background: 'var(--surface)',
        border: '1px solid var(--border)',
        borderRadius: 'var(--radius-lg)',
        boxShadow: 'var(--shadow-sm)',
        padding: secondary ? '1rem 1.15rem' : '1.1rem 1.25rem',
        display: 'flex',
        flexDirection: 'column',
        gap: '0.6rem',
      }}
    >
      <div style={{ display: 'flex', alignItems: 'flex-start', justifyContent: 'space-between', gap: '0.75rem' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: '0.55rem' }}>
          <span
            style={{
              width: 30,
              height: 30,
              borderRadius: 8,
              background: 'var(--surface-tint)',
              border: '1px solid var(--border)',
              color: 'var(--mode-accent)',
              display: 'inline-flex',
              alignItems: 'center',
              justifyContent: 'center',
              flexShrink: 0,
            }}
          >
            <Icon size={15} />
          </span>
          <span
            style={{
              fontSize: secondary ? '0.86rem' : '0.9rem',
              fontWeight: 700,
              color: 'var(--text)',
              lineHeight: 1.3,
            }}
          >
            {persona.role}
          </span>
        </div>
        {persona.status && <StatusPill status={persona.status} />}
      </div>
      <p
        style={{
          fontSize: '0.82rem',
          color: 'var(--text-muted)',
          fontStyle: 'italic',
          lineHeight: 1.5,
          margin: 0,
        }}
      >
        {persona.quote}
      </p>
      <ul
        style={{
          paddingLeft: '1.1rem',
          margin: 0,
          display: 'flex',
          flexDirection: 'column',
          gap: '0.25rem',
        }}
      >
        {persona.needs.map((need, i) => (
          <li key={i} style={{ fontSize: '0.8rem', color: 'var(--text-secondary)', lineHeight: 1.45 }}>
            {need}
          </li>
        ))}
      </ul>
    </div>
  )
}

export default function PersonasSection() {
  const [open, setOpen] = useState(false)

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '1rem' }}>
      <div style={{ display: 'flex', justifyContent: 'center' }}>
        <button
          type="button"
          className="btn-secondary"
          onClick={() => setOpen((o) => !o)}
          aria-expanded={open}
        >
          {open ? <ChevronUp size={15} /> : <ChevronDown size={15} />}
          <span>Who is Walkies designed for?</span>
        </button>
      </div>

      {open && (
        <div style={{ display: 'flex', flexDirection: 'column', gap: '1.35rem' }}>
          <div>
            <p
              style={{
                fontSize: '0.73rem',
                fontWeight: 700,
                letterSpacing: '0.08em',
                textTransform: 'uppercase',
                color: 'var(--mode-accent)',
                marginBottom: '0.6rem',
              }}
            >
              Built for Active &amp; Glycemic Self-Management
            </p>
            <div
              style={{
                display: 'grid',
                gridTemplateColumns: 'repeat(auto-fill, minmax(290px, 1fr))',
                gap: '0.75rem',
              }}
            >
              {PRIMARY_PERSONAS.map((p) => (
                <PersonaCard key={p.id} persona={p} />
              ))}
            </div>
          </div>

          <div>
            <p
              style={{
                fontSize: '0.73rem',
                fontWeight: 700,
                letterSpacing: '0.08em',
                textTransform: 'uppercase',
                color: 'var(--text-muted)',
                marginBottom: '0.6rem',
              }}
            >
              Clinical &amp; Care Team Sharing
            </p>
            <div
              style={{
                display: 'grid',
                gridTemplateColumns: 'repeat(auto-fill, minmax(290px, 1fr))',
                gap: '0.75rem',
              }}
            >
              {SECONDARY_PERSONAS.map((p) => (
                <PersonaCard key={p.id} persona={p} secondary />
              ))}
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
