import { GoogleLogin } from '@react-oauth/google'
import { Activity, ArrowRight, CalendarClock, Dumbbell, KeyRound, Share2 } from 'lucide-react'
import PersonasSection from './PersonasSection'

const GOOGLE_CLIENT_ID_CONFIGURED = Boolean(import.meta.env.VITE_GOOGLE_CLIENT_ID)

export default function LandingPage({ onLoginSuccess, onLoginError, onOpenShare }) {
  return (
    <div className="landing-shell">
      <section className="landing-hero">
        <div
          style={{
            display: 'inline-flex',
            alignItems: 'center',
            gap: '0.45rem',
            padding: '0.28rem 0.78rem',
            borderRadius: '999px',
            background: 'var(--exercise-accent-soft)',
            border: '1px solid var(--exercise-accent-border)',
            color: 'var(--exercise-accent)',
            fontSize: '0.76rem',
            fontWeight: 700,
            letterSpacing: '0.04em',
            textTransform: 'uppercase',
          }}
        >
          <Activity size={14} />
          <span>Clinical-Athletic Glycemic Intelligence</span>
        </div>

        <div style={{ maxWidth: 680 }}>
          <h1
            style={{
              fontSize: 'clamp(1.75rem, 3.6vw, 2.5rem)',
              fontWeight: 800,
              letterSpacing: '-0.03em',
              color: 'var(--text)',
              lineHeight: 1.15,
              marginBottom: '0.7rem',
            }}
          >
            Walkies
          </h1>
          <p style={{ fontSize: '1.02rem', color: 'var(--text-muted)', lineHeight: 1.6 }}>
            Two purpose-built workspaces uniting Garmin wearables with Medtronic CareLink, Dexcom, and Tandem telemetry — separate structured workouts from 24-hour daily living trends without losing the full glycemic picture.
          </p>
        </div>

        <div className="landing-modes-grid">
          <div className="landing-mode-card landing-mode-card--exercise">
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', color: 'var(--exercise-accent)', fontWeight: 700, fontSize: '0.94rem' }}>
              <Dumbbell size={18} />
              <span>Exercise Mode</span>
            </div>
            <p style={{ fontSize: '0.84rem', color: 'var(--text-secondary)', lineHeight: 1.5, margin: 0 }}>
              Analyze walks, hikes, runs, rides, strength, HIIT, and indoor sessions with personalized %HRR zones, glucose drop-rate curves, SmartGuard/IOB overlays, and recurring GPS Route Compare.
            </p>
          </div>

          <div className="landing-mode-card landing-mode-card--lifestyle">
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem', color: 'var(--lifestyle-accent)', fontWeight: 700, fontSize: '0.94rem' }}>
              <CalendarClock size={18} />
              <span>Lifestyle Mode</span>
            </div>
            <p style={{ fontSize: '0.84rem', color: 'var(--text-secondary)', lineHeight: 1.5, margin: 0 }}>
              Correlate 24-hour 15-minute intraday step epochs with continuous glucose, Time In Range, paired workout sequencing, and multi-day living trends across weeks.
            </p>
          </div>
        </div>

        <div className="landing-auth-grid">
          <div className="landing-auth-box">
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.45rem', fontWeight: 700, fontSize: '0.92rem', color: 'var(--text)' }}>
              <KeyRound size={16} style={{ color: 'var(--exercise-accent)' }} />
              <span>Sign In to Your Workspace</span>
            </div>
            <p className="hint" style={{ margin: 0 }}>
              Access your isolated activity library, direct Garmin/CareLink/Dexcom sync, and clinical profile.
            </p>
            <div style={{ marginTop: '0.35rem' }}>
              {GOOGLE_CLIENT_ID_CONFIGURED ? (
                <GoogleLogin onSuccess={onLoginSuccess} onError={onLoginError} />
              ) : (
                <p className="msg-error" style={{ margin: 0 }}>
                  Missing VITE_GOOGLE_CLIENT_ID. Configure frontend environment before enabling Google login.
                </p>
              )}
            </div>
          </div>

          <div className="landing-auth-box">
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.45rem', fontWeight: 700, fontSize: '0.92rem', color: 'var(--text)' }}>
              <Share2 size={16} style={{ color: 'var(--lifestyle-accent)' }} />
              <span>Inspect a Shared Analysis</span>
            </div>
            <p className="hint" style={{ margin: 0 }}>
              Have a read-only share code from a user or clinic? Open it directly without an account.
            </p>
            <form
              onSubmit={(e) => {
                e.preventDefault()
                const val = e.currentTarget.elements.shareCode.value.trim()
                if (val) onOpenShare(val)
              }}
              style={{ display: 'flex', gap: '0.5rem', marginTop: '0.35rem' }}
            >
              <input
                name="shareCode"
                type="text"
                className="ui-input"
                placeholder="Enter share code or token"
                required
                style={{ flex: 1, minWidth: 0 }}
              />
              <button className="btn-primary" type="submit">
                <span>Open</span>
                <ArrowRight size={14} />
              </button>
            </form>
          </div>
        </div>
      </section>

      <PersonasSection />
    </div>
  )
}
