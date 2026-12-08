import {
  Activity,
  Bike,
  Dumbbell,
  Footprints,
  HeartPulse,
  Mountain,
  Snowflake,
  Sparkles,
  Waves,
  Zap,
} from 'lucide-react'
import { getSportMeta } from '../utils/activityTypes'

const ICON_MAP = {
  footprints: Footprints,
  mountain: Mountain,
  bike: Bike,
  dumbbell: Dumbbell,
  zap: Zap,
  waves: Waves,
  sparkles: Sparkles,
  'heart-pulse': HeartPulse,
  snowflake: Snowflake,
  activity: Activity,
}

export default function SportIcon({ sportType, size = 16, className = '', style }) {
  const meta = getSportMeta(sportType)
  const IconComp = ICON_MAP[meta.icon] || Activity
  return <IconComp size={size} className={className} style={style} aria-hidden="true" />
}
