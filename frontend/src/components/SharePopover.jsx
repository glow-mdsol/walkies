import { useCallback, useEffect, useRef, useState } from 'react'
import { Check, Copy, Link2, Plus, Share2, Trash2, X } from 'lucide-react'
import { useToast } from '../context/ToastContext'
import { useConfirm } from '../context/ConfirmContext'

/**
 * Compact Share Popover supporting:
 * - shareType === 'walk'  (requires walkId)
 * - shareType === 'daily' | 'range' (requires startDate, endDate)
 */
export default function SharePopover({
  apiFetch,
  shareType = 'walk',
  walkId = null,
  startDate = null,
  endDate = null,
  label = 'Share',
}) {
  const toast = useToast()
  const confirm = useConfirm()
  const [open, setOpen] = useState(false)
  const [links, setLinks] = useState([])
  const [loading, setLoading] = useState(false)
  const [creating, setCreating] = useState(false)
  const [copiedToken, setCopiedToken] = useState(null)
  const anchorRef = useRef(null)

  const loadLinks = useCallback(async () => {
    if (!apiFetch) return
    setLoading(true)
    try {
      let url = ''
      if (shareType === 'walk') {
        if (!walkId) return
        url = `/api/activities/${encodeURIComponent(walkId)}/share-links`
      } else {
        if (!startDate || !endDate) return
        url = `/api/daily/share-links?start_date=${encodeURIComponent(startDate)}&end_date=${encodeURIComponent(endDate)}&share_type=${encodeURIComponent(shareType)}`
      }
      const res = await apiFetch(url)
      if (res.ok) {
        const data = await res.json()
        setLinks(data.links || [])
      }
    } catch {
      setLinks([])
    } finally {
      setLoading(false)
    }
  }, [apiFetch, shareType, walkId, startDate, endDate])

  useEffect(() => {
    if (open) {
      loadLinks()
    }
  }, [open, loadLinks])

  useEffect(() => {
    if (!open) return undefined
    const handleOutside = (e) => {
      if (anchorRef.current && !anchorRef.current.contains(e.target)) {
        setOpen(false)
      }
    }
    const handleEsc = (e) => {
      if (e.key === 'Escape') setOpen(false)
    }
    document.addEventListener('mousedown', handleOutside)
    window.addEventListener('keydown', handleEsc)
    return () => {
      document.removeEventListener('mousedown', handleOutside)
      window.removeEventListener('keydown', handleEsc)
    }
  }, [open])

  const copyUrl = async (token) => {
    const absolute = `${window.location.origin}/?share=${token}`
    try {
      if (navigator?.clipboard?.writeText) {
        await navigator.clipboard.writeText(absolute)
        setCopiedToken(token)
        toast.success('Share link copied', 'Anyone with this read-only link can inspect this view.')
        window.setTimeout(() => setCopiedToken((curr) => (curr === token ? null : curr)), 2000)
      } else {
        toast.info('Share link ready', absolute)
      }
    } catch {
      toast.info('Share link ready', absolute)
    }
  }

  const handleCreate = async () => {
    if (!apiFetch) return
    setCreating(true)
    try {
      let res
      if (shareType === 'walk') {
        res = await apiFetch(`/api/walks/${encodeURIComponent(walkId)}/share-links`, {
          method: 'POST',
        })
      } else {
        res = await apiFetch('/api/daily/share-links', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            share_type: shareType,
            start_date: startDate,
            end_date: endDate,
            expires_in_days: 30,
          }),
        })
      }
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'Failed to create share link')
      await loadLinks()
      if (payload.token) {
        await copyUrl(payload.token)
      } else {
        toast.success('Public share link created')
      }
    } catch (err) {
      toast.error('Could not create share link', err.message || 'Please try again.')
    } finally {
      setCreating(false)
    }
  }

  const handleRevoke = async (token) => {
    const ok = await confirm({
      title: 'Revoke share link?',
      description: 'Anyone holding this link will immediately lose read-only access to this view.',
      confirmLabel: 'Revoke Link',
      tone: 'danger',
    })
    if (!ok) return
    try {
      const res = await apiFetch(`/api/share-links/${encodeURIComponent(token)}`, {
        method: 'DELETE',
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'Failed to revoke share link')
      toast.success('Share link revoked')
      await loadLinks()
    } catch (err) {
      toast.error('Could not revoke link', err.message || 'Please try again.')
    }
  }

  if (!apiFetch) return null

  return (
    <div className="popover-anchor" ref={anchorRef}>
      <button
        type="button"
        className={`btn-secondary${open ? ' btn-header-pill--active' : ''}`}
        onClick={() => setOpen((prev) => !prev)}
        aria-expanded={open}
        aria-haspopup="dialog"
      >
        <Share2 size={14} />
        <span>{label}</span>
        {links.length > 0 && (
          <span
            className="mono-num"
            style={{
              fontSize: '0.7rem',
              padding: '0.05rem 0.35rem',
              borderRadius: '999px',
              background: 'var(--mode-accent-soft)',
              color: 'var(--mode-accent)',
            }}
          >
            {links.length}
          </span>
        )}
      </button>

      {open && (
        <div className="popover-card" role="dialog" aria-label="Share read-only links">
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: '0.4rem', fontWeight: 700, fontSize: '0.88rem', color: 'var(--text)' }}>
              <Link2 size={15} style={{ color: 'var(--mode-accent)' }} />
              <span>Read-Only Share Links</span>
            </div>
            <button
              type="button"
              className="toast-close"
              aria-label="Close share popover"
              onClick={() => setOpen(false)}
            >
              <X size={15} />
            </button>
          </div>

          <p className="hint" style={{ margin: 0 }}>
            Generate a scoped link for clinicians, coaches, or caregivers. Revoke anytime without exposing other records.
          </p>

          <button
            type="button"
            className="btn-primary"
            onClick={handleCreate}
            disabled={creating}
            style={{ width: '100%' }}
          >
            <Plus size={15} />
            <span>{creating ? 'Creating link…' : 'Create & Copy Share Link'}</span>
          </button>

          <div style={{ display: 'flex', flexDirection: 'column', gap: '0.45rem', maxHeight: 210, overflowY: 'auto' }}>
            {loading ? (
              <div className="hint" style={{ textAlign: 'center', padding: '0.5rem 0' }}>Loading active links…</div>
            ) : links.length === 0 ? (
              <div className="hint" style={{ textAlign: 'center', padding: '0.45rem 0' }}>
                No active share links for this view yet.
              </div>
            ) : (
              links.map((link) => {
                const token = link.token
                const shortToken = token?.length > 14 ? `${token.slice(0, 8)}…${token.slice(-4)}` : token
                return (
                  <div
                    key={token}
                    style={{
                      display: 'flex',
                      alignItems: 'center',
                      justifyContent: 'space-between',
                      gap: '0.4rem',
                      padding: '0.45rem 0.55rem',
                      borderRadius: 'var(--radius-sm)',
                      background: 'var(--surface-tint)',
                      border: '1px solid var(--border)',
                    }}
                  >
                    <div style={{ minWidth: 0 }}>
                      <div className="mono-num" style={{ fontSize: '0.76rem', fontWeight: 600, color: 'var(--text)' }}>
                        ?share={shortToken}
                      </div>
                      {link.created_at && (
                        <div style={{ fontSize: '0.68rem', color: 'var(--text-muted)' }}>
                          Created {String(link.created_at).slice(0, 10)}
                        </div>
                      )}
                    </div>
                    <div style={{ display: 'flex', gap: '0.25rem', flexShrink: 0 }}>
                      <button
                        type="button"
                        className="btn-icon"
                        style={{ width: 28, height: 28, padding: 0 }}
                        title="Copy share URL"
                        aria-label="Copy share URL"
                        onClick={() => copyUrl(token)}
                      >
                        {copiedToken === token ? <Check size={13} style={{ color: 'var(--status-ok)' }} /> : <Copy size={13} />}
                      </button>
                      <button
                        type="button"
                        className="btn-icon"
                        style={{ width: 28, height: 28, padding: 0, color: 'var(--status-danger)' }}
                        title="Revoke share link"
                        aria-label="Revoke share link"
                        onClick={() => handleRevoke(token)}
                      >
                        <Trash2 size={13} />
                      </button>
                    </div>
                  </div>
                )
              })
            )}
          </div>
        </div>
      )}
    </div>
  )
}
