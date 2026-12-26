import { CalendarClock, Dumbbell, UtensilsCrossed } from 'lucide-react'

/**
 * Fixed thumb-friendly bottom navigation bar shown on mobile viewports (<= 768px).
 */
export default function MobileBottomNav({
  activeSection, // 'exercise' | 'lifestyle' | 'food'
  onSelectExercise,
  onSelectLifestyle,
  onSelectFood,
}) {
  return (
    <nav className="mobile-bottom-nav" aria-label="Mobile Navigation">
      <button
        type="button"
        className={`mobile-bottom-nav-btn${activeSection === 'exercise' ? ' mobile-bottom-nav-btn--active mobile-bottom-nav-btn--exercise' : ''}`}
        onClick={onSelectExercise}
      >
        <Dumbbell size={20} />
        <span>Exercise</span>
      </button>

      <button
        type="button"
        className={`mobile-bottom-nav-btn${activeSection === 'lifestyle' ? ' mobile-bottom-nav-btn--active mobile-bottom-nav-btn--lifestyle' : ''}`}
        onClick={onSelectLifestyle}
      >
        <CalendarClock size={20} />
        <span>Lifestyle</span>
      </button>

      <button
        type="button"
        className={`mobile-bottom-nav-btn mobile-bottom-nav-btn--food${activeSection === 'food' ? ' mobile-bottom-nav-btn--active' : ''}`}
        onClick={onSelectFood}
      >
        <UtensilsCrossed size={20} />
        <span>Log Food</span>
      </button>
    </nav>
  )
}
