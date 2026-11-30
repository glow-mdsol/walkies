"""Binary Garmin FIT, GPX route, and walk-level CareLink CSV parsers."""

from __future__ import annotations

import csv
import struct
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

FIT_EPOCH = datetime(1989, 12, 31, tzinfo=timezone.utc)


def _read_u16(data: bytes, pos: int, little_endian: bool) -> int:
    fmt = "<H" if little_endian else ">H"
    return struct.unpack_from(fmt, data, pos)[0]


def _read_u32(data: bytes, pos: int, little_endian: bool) -> int:
    fmt = "<I" if little_endian else ">I"
    return struct.unpack_from(fmt, data, pos)[0]


def _read_s32(data: bytes, pos: int, little_endian: bool) -> int:
    fmt = "<i" if little_endian else ">i"
    return struct.unpack_from(fmt, data, pos)[0]


def _read_s8(data: bytes, pos: int) -> int:
    return struct.unpack_from("<b", data, pos)[0]


def _safe_float(value: str | None) -> float | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _fit_start_datetime(data: bytes) -> datetime | None:
    """Return the first timestamp from a FIT file, or None."""
    try:
        if len(data) < 12 or data[8:12] != b".FIT":
            return None

        header_size = data[0]
        data_size = struct.unpack_from("<I", data, 4)[0]
        pos = header_size
        end = min(header_size + data_size, len(data))

        definitions: dict = {}

        while pos < end:
            header_byte = data[pos]
            pos += 1

            if header_byte & 0x80:
                local_num = (header_byte >> 5) & 0x03
                if local_num not in definitions:
                    break
                pos += sum(fs for _, fs, _ in definitions[local_num])
            else:
                local_num = header_byte & 0x0F
                if header_byte & 0x40:
                    pos += 1
                    little_endian = data[pos] == 0
                    pos += 3
                    num_fields = data[pos]
                    pos += 1
                    fields = []
                    for _ in range(num_fields):
                        fields.append((data[pos], data[pos + 1], little_endian))
                        pos += 3
                    definitions[local_num] = fields
                else:
                    if local_num not in definitions:
                        break
                    ts_value = None
                    for fnum, fsize, little_endian in definitions[local_num]:
                        if fnum == 253 and fsize == 4:
                            fmt = "<I" if little_endian else ">I"
                            ts_value = struct.unpack_from(fmt, data, pos)[0]
                        pos += fsize
                    if ts_value is not None:
                        return FIT_EPOCH + timedelta(seconds=ts_value)
    except Exception:
        pass
    return None


def _fit_time_bounds(data: bytes) -> tuple[datetime | None, datetime | None]:
    parsed = _parse_fit_records(data)
    points = parsed.get("points", [])
    if points:
        start_dt = datetime.fromisoformat(points[0]["timestamp_iso"])
        end_dt = datetime.fromisoformat(points[-1]["timestamp_iso"])
        return start_dt, end_dt

    start_dt = _fit_start_datetime(data)
    return start_dt, start_dt


def _fit_file_identity(data: bytes) -> str | None:
    """Return a stable identity from the FIT file_id message, or None."""
    try:
        if len(data) < 12 or data[8:12] != b".FIT":
            return None

        header_size = data[0]
        data_size = struct.unpack_from("<I", data, 4)[0]
        pos = header_size
        end = min(header_size + data_size, len(data))

        definitions: dict[int, dict] = {}

        while pos < end:
            header_byte = data[pos]
            pos += 1

            if header_byte & 0x80:
                local_num = (header_byte >> 5) & 0x03
                definition = definitions.get(local_num)
                if definition is None:
                    break
                pos += sum(field_size for _, field_size, _ in definition["fields"])
                continue

            local_num = header_byte & 0x0F
            if header_byte & 0x40:
                if pos + 5 > end:
                    break
                pos += 1
                little_endian = data[pos] == 0
                pos += 1
                global_msg_num = _read_u16(data, pos, little_endian)
                pos += 2
                num_fields = data[pos]
                pos += 1

                fields = []
                for _ in range(num_fields):
                    if pos + 3 > end:
                        pos = end
                        break
                    fields.append((data[pos], data[pos + 1], little_endian))
                    pos += 3

                if header_byte & 0x20:
                    if pos >= end:
                        break
                    num_dev_fields = data[pos]
                    pos += 1
                    pos += 3 * num_dev_fields

                definitions[local_num] = {"global_msg_num": global_msg_num, "fields": fields}
                continue

            definition = definitions.get(local_num)
            if definition is None:
                break

            fields = definition["fields"]
            if definition["global_msg_num"] != 0:
                pos += sum(field_size for _, field_size, _ in fields)
                continue

            file_type = None
            manufacturer = None
            product = None
            serial_number = None
            time_created = None

            for field_num, field_size, little_endian in fields:
                if pos + field_size > end:
                    pos = end
                    break
                if field_num == 0 and field_size == 1:
                    file_type = data[pos]
                elif field_num == 1 and field_size == 2:
                    manufacturer = _read_u16(data, pos, little_endian)
                elif field_num == 2 and field_size == 2:
                    product = _read_u16(data, pos, little_endian)
                elif field_num == 2 and field_size == 4:
                    product = _read_u32(data, pos, little_endian)
                elif field_num == 3 and field_size == 4:
                    serial_number = _read_u32(data, pos, little_endian)
                elif field_num == 4 and field_size == 4:
                    time_created = _read_u32(data, pos, little_endian)
                pos += field_size

            if serial_number is None or time_created is None:
                return None

            parts = [
                str(file_type if file_type is not None else ""),
                str(manufacturer if manufacturer is not None else ""),
                str(product if product is not None else ""),
                str(serial_number),
                str(time_created),
            ]
            return ":".join(parts)
    except Exception:
        pass
    return None


def _fit_start_date(data: bytes) -> str | None:
    """Return the start date (YYYY-MM-DD) from a FIT file, or None."""
    dt = _fit_start_datetime(data)
    return dt.strftime("%Y-%m-%d") if dt is not None else None


def _parse_fit_records(data: bytes) -> dict:
    if len(data) < 12 or data[8:12] != b".FIT":
        return {"points": [], "track": [], "session": {}, "laps": []}

    header_size = data[0]
    data_size = struct.unpack_from("<I", data, 4)[0]
    pos = header_size
    end = min(header_size + data_size, len(data))

    definitions: dict[int, dict] = {}
    last_timestamp: int | None = None
    points: list[dict] = []
    session: dict = {}
    sport_msg: dict = {}
    laps: list[dict] = []

    def _new_record_entry(ts_val: int | None = None) -> dict:
        return {
            "timestamp": ts_val,
            "lat": None,
            "lon": None,
            "hr": None,
            "cadence": None,
            "distance_m": None,
            "speed_mps": None,
            "power_w": None,
            "altitude_m": None,
            "temperature_c": None,
        }

    def _parse_record_field(entry: dict, field_num: int, field_size: int, fpos: int, little_endian: bool) -> None:
        if field_num == 0 and field_size == 4:
            raw = _read_s32(data, fpos, little_endian)
            if raw != 0x7FFFFFFF:
                entry["lat"] = raw * 180.0 / (2 ** 31)
        elif field_num == 1 and field_size == 4:
            raw = _read_s32(data, fpos, little_endian)
            if raw != 0x7FFFFFFF:
                entry["lon"] = raw * 180.0 / (2 ** 31)
        elif field_num == 2 and field_size == 2:
            raw = _read_u16(data, fpos, little_endian)
            if raw != 0xFFFF:
                entry["altitude_m"] = (raw / 5.0) - 500.0
        elif field_num == 78 and field_size == 4:
            raw = _read_u32(data, fpos, little_endian)
            if raw != 0xFFFFFFFF:
                entry["altitude_m"] = (raw / 5.0) - 500.0
        elif field_num == 3 and field_size == 1:
            raw = data[fpos]
            if raw != 0xFF:
                entry["hr"] = raw
        elif field_num == 4 and field_size == 1:
            raw = data[fpos]
            if raw != 0xFF:
                entry["cadence"] = raw
        elif field_num == 5 and field_size == 4:
            raw = _read_u32(data, fpos, little_endian)
            if raw != 0xFFFFFFFF:
                entry["distance_m"] = raw / 100.0
        elif field_num == 6 and field_size == 2:
            raw = _read_u16(data, fpos, little_endian)
            if raw != 0xFFFF:
                entry["speed_mps"] = raw / 1000.0
        elif field_num == 73 and field_size == 4:
            raw = _read_u32(data, fpos, little_endian)
            if raw != 0xFFFFFFFF:
                entry["speed_mps"] = raw / 1000.0
        elif field_num == 7 and field_size == 2:
            raw = _read_u16(data, fpos, little_endian)
            if raw != 0xFFFF:
                entry["power_w"] = raw
        elif field_num == 13 and field_size == 1:
            raw = _read_s8(data, fpos)
            if raw != 0x7F:
                entry["temperature_c"] = raw

    while pos < end:
        header_byte = data[pos]
        pos += 1

        if header_byte & 0x80:
            local_num = (header_byte >> 5) & 0x03
            if local_num not in definitions:
                break
            definition = definitions[local_num]
            fields = definition["fields"]
            gnum = definition["global_msg_num"]
            is_record = gnum == 20
            compressed_offset = header_byte & 0x1F
            timestamp = None
            if last_timestamp is not None:
                candidate = (last_timestamp & ~0x1F) | compressed_offset
                if candidate < last_timestamp:
                    candidate += 0x20
                timestamp = candidate
                last_timestamp = candidate

            entry = _new_record_entry(timestamp)
            for field_num, field_size, little_endian in fields:
                if pos + field_size > end:
                    pos = end
                    break
                if is_record:
                    _parse_record_field(entry, field_num, field_size, pos, little_endian)
                pos += field_size

            if is_record and entry["timestamp"] is not None:
                dt = FIT_EPOCH + timedelta(seconds=entry["timestamp"])
                entry["timestamp_iso"] = dt.isoformat()
                points.append(entry)
            continue

        local_num = header_byte & 0x0F
        if header_byte & 0x40:
            if pos + 5 > end:
                break
            pos += 1
            little_endian = data[pos] == 0
            pos += 1
            global_msg_num = _read_u16(data, pos, little_endian)
            pos += 2
            num_fields = data[pos]
            pos += 1

            fields = []
            for _ in range(num_fields):
                if pos + 3 > end:
                    pos = end
                    break
                field_num = data[pos]
                field_size = data[pos + 1]
                fields.append((field_num, field_size, little_endian))
                pos += 3

            if header_byte & 0x20:
                if pos >= end:
                    break
                num_dev_fields = data[pos]
                pos += 1
                pos += 3 * num_dev_fields

            definitions[local_num] = {"global_msg_num": global_msg_num, "fields": fields}
            continue

        if local_num not in definitions:
            break

        definition = definitions[local_num]
        fields = definition["fields"]
        gnum = definition["global_msg_num"]
        is_record = gnum == 20
        is_session = gnum == 18
        is_lap = gnum == 19
        is_sport = gnum == 12
        timestamp = None
        entry = _new_record_entry(None) if is_record else {}
        lap_entry: dict = {} if is_lap else {}

        for field_num, field_size, little_endian in fields:
            if pos + field_size > end:
                pos = end
                break
            if field_num == 253 and field_size == 4:
                raw = _read_u32(data, pos, little_endian)
                if raw != 0xFFFFFFFF:
                    timestamp = raw
                    last_timestamp = raw
            elif is_record:
                _parse_record_field(entry, field_num, field_size, pos, little_endian)
            elif is_session:
                if field_num == 5 and field_size == 1 and data[pos] != 0xFF:
                    session["sport_id"] = data[pos]
                elif field_num == 6 and field_size == 1 and data[pos] != 0xFF:
                    session["sub_sport_id"] = data[pos]
                elif field_num == 7 and field_size == 4:
                    raw = _read_u32(data, pos, little_endian)
                    if raw != 0xFFFFFFFF:
                        session["total_elapsed_time_s"] = raw / 1000.0
                elif field_num == 9 and field_size == 4:
                    raw = _read_u32(data, pos, little_endian)
                    if raw != 0xFFFFFFFF:
                        session["total_distance_m"] = raw / 100.0
                elif field_num == 11 and field_size == 2:
                    raw = _read_u16(data, pos, little_endian)
                    if raw != 0xFFFF:
                        session["total_calories"] = raw
                elif field_num == 16 and field_size == 1 and data[pos] != 0xFF:
                    session["avg_hr"] = data[pos]
                elif field_num == 17 and field_size == 1 and data[pos] != 0xFF:
                    session["max_hr"] = data[pos]
                elif field_num == 18 and field_size == 1 and data[pos] != 0xFF:
                    session["avg_cadence"] = data[pos]
                elif field_num == 19 and field_size == 1 and data[pos] != 0xFF:
                    session["max_cadence"] = data[pos]
                elif field_num == 20 and field_size == 2:
                    raw = _read_u16(data, pos, little_endian)
                    if raw != 0xFFFF:
                        session["avg_power_w"] = raw
                elif field_num == 21 and field_size == 2:
                    raw = _read_u16(data, pos, little_endian)
                    if raw != 0xFFFF:
                        session["max_power_w"] = raw
            elif is_sport:
                if field_num == 0 and field_size == 1 and data[pos] != 0xFF:
                    sport_msg["sport_id"] = data[pos]
                elif field_num == 1 and field_size == 1 and data[pos] != 0xFF:
                    sport_msg["sub_sport_id"] = data[pos]
            elif is_lap:
                if field_num == 2 and field_size == 4:
                    raw = _read_u32(data, pos, little_endian)
                    if raw != 0xFFFFFFFF:
                        lap_entry["start_time"] = (FIT_EPOCH + timedelta(seconds=raw)).isoformat()
                elif field_num == 7 and field_size == 4:
                    raw = _read_u32(data, pos, little_endian)
                    if raw != 0xFFFFFFFF:
                        lap_entry["total_elapsed_time_s"] = raw / 1000.0
                elif field_num == 9 and field_size == 4:
                    raw = _read_u32(data, pos, little_endian)
                    if raw != 0xFFFFFFFF:
                        lap_entry["total_distance_m"] = raw / 100.0
                elif field_num == 15 and field_size == 1 and data[pos] != 0xFF:
                    lap_entry["avg_hr"] = data[pos]
                elif field_num == 16 and field_size == 1 and data[pos] != 0xFF:
                    lap_entry["max_hr"] = data[pos]
                elif field_num == 19 and field_size == 2:
                    raw = _read_u16(data, pos, little_endian)
                    if raw != 0xFFFF:
                        lap_entry["avg_power_w"] = raw
                elif field_num == 23 and field_size == 1 and data[pos] != 0xFF:
                    lap_entry["intensity"] = data[pos]
            pos += field_size

        if is_record and timestamp is not None:
            entry["timestamp"] = timestamp
            dt = FIT_EPOCH + timedelta(seconds=timestamp)
            entry["timestamp_iso"] = dt.isoformat()
            points.append(entry)
        elif is_lap and lap_entry:
            laps.append(lap_entry)

    if "sport_id" not in session and "sport_id" in sport_msg:
        session["sport_id"] = sport_msg["sport_id"]
    if "sub_sport_id" not in session and "sub_sport_id" in sport_msg:
        session["sub_sport_id"] = sport_msg["sub_sport_id"]

    points.sort(key=lambda p: p["timestamp"])
    track = [
        [p["lat"], p["lon"], p["hr"]]
        for p in points
        if p["lat"] is not None and p["lon"] is not None and not (abs(p["lat"]) < 1.0 and abs(p["lon"]) < 1.0)
    ]
    return {"points": points, "track": track, "session": session, "laps": laps}


def _fit_activity_metadata(data: bytes, garmin_type_key: str | None = None) -> dict:
    """Extract normalized sport_type, sub_sport, modality, is_indoor, and time bounds from FIT bytes."""
    from telemetry.activity_types import (
        classify_modality,
        detect_is_indoor,
        normalize_fit_sport,
        normalize_garmin_type_key,
    )

    parsed = _parse_fit_records(data)
    points = parsed.get("points", [])
    track = parsed.get("track", [])
    session = parsed.get("session", {}) or {}
    laps = parsed.get("laps", []) or []

    sport_id = session.get("sport_id")
    sub_sport_id = session.get("sub_sport_id")
    if sport_id is not None or sub_sport_id is not None:
        sport_type, sub_sport = normalize_fit_sport(sport_id, sub_sport_id)
    elif garmin_type_key:
        sport_type, sub_sport = normalize_garmin_type_key(garmin_type_key)
    else:
        sport_type, sub_sport = "walking", None

    # Refine generic FIT sport="other" when Garmin Connect typeKey is more specific
    if sport_type == "other" and garmin_type_key:
        g_sport, g_sub = normalize_garmin_type_key(garmin_type_key)
        if g_sport != "other":
            sport_type = g_sport
            sub_sport = sub_sport or g_sub

    distances = [p["distance_m"] for p in points if p.get("distance_m") is not None]
    total_distance_m = session.get("total_distance_m")
    if total_distance_m is None and distances:
        total_distance_m = max(distances) - min(distances)

    is_indoor = detect_is_indoor(sport_type, sub_sport, track=track, distance_m=total_distance_m)
    modality_auto = classify_modality(sport_type, sub_sport, activity_points=points, laps=laps)

    start_dt = datetime.fromisoformat(points[0]["timestamp_iso"]) if points else _fit_start_datetime(data)
    end_dt = datetime.fromisoformat(points[-1]["timestamp_iso"]) if points else start_dt

    return {
        "sport_type": sport_type,
        "sub_sport": sub_sport,
        "modality": modality_auto,
        "modality_auto": modality_auto,
        "modality_override": None,
        "modality_source": "auto",
        "is_indoor": is_indoor,
        "start_dt": start_dt,
        "end_dt": end_dt,
        "session": session,
        "laps": laps,
    }


def _parse_gpx_track(gpx_path: Path) -> list[list[float]]:
    try:
        tree = ET.parse(gpx_path)
        root = tree.getroot()
    except Exception:
        return []

    ns = {"gpx": "http://www.topografix.com/GPX/1/1"}
    points: list[list[float]] = []
    for node in root.findall(".//gpx:trkpt", ns):
        lat = _safe_float(node.attrib.get("lat"))
        lon = _safe_float(node.attrib.get("lon"))
        if lat is None or lon is None:
            continue
        points.append([lat, lon])
    return points


def _parse_carelink_datetime(text: str | None) -> datetime | None:
    if not text:
        return None
    cleaned = text.strip()
    if not cleaned:
        return None

    for fmt in ("%Y/%m/%d %H:%M:%S", "%d/%m/%Y %H:%M:%S"):
        try:
            return datetime.strptime(cleaned, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue

    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


def _parse_carelink_csv(csv_path: Path) -> dict:
    rows = []
    with csv_path.open("r", encoding="utf-8-sig", errors="ignore", newline="") as f:
        reader = csv.reader(f)
        header = None
        for row in reader:
            if row and row[0] == "Index" and "Date" in row and "Time" in row:
                header = row
                break
        if header is None:
            return {"bg": [], "basal": [], "bolus": []}

        indexes = {name: idx for idx, name in enumerate(header)}
        for row in reader:
            if len(row) < 3:
                continue
            date_text = row[indexes.get("Date", 1)] if indexes.get("Date", 1) < len(row) else ""
            time_text = row[indexes.get("Time", 2)] if indexes.get("Time", 2) < len(row) else ""
            if not date_text or not time_text:
                continue
            try:
                ts = datetime.strptime(f"{date_text} {time_text}", "%Y/%m/%d %H:%M:%S").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            rows.append((ts, row, indexes))

    bg_points = []
    basal_points = []
    bolus_events = []
    smartguard_events = []

    for ts, row, indexes in rows:
        iso = ts.isoformat()

        sensor_col = indexes.get("Sensor Glucose (mmol/L)")
        meter_col = indexes.get("BG Reading (mmol/L)")
        sensor_bg = _safe_float(row[sensor_col]) if sensor_col is not None and sensor_col < len(row) else None
        meter_bg = _safe_float(row[meter_col]) if meter_col is not None and meter_col < len(row) else None
        if sensor_bg is not None or meter_bg is not None:
            bg_value = sensor_bg if sensor_bg is not None else meter_bg
            bg_points.append({"timestamp": iso, "bg": bg_value})

        basal_col = indexes.get("Basal Rate (U/h)")
        basal_rate = _safe_float(row[basal_col]) if basal_col is not None and basal_col < len(row) else None
        if basal_rate is not None:
            basal_points.append({"timestamp": iso, "rate": basal_rate})

        bolus_col = indexes.get("Bolus Volume Delivered (U)")
        bolus_units = _safe_float(row[bolus_col]) if bolus_col is not None and bolus_col < len(row) else None
        if bolus_units is not None and bolus_units > 0:
            bolus_events.append({"timestamp": iso, "units": bolus_units})

        suspend_col = indexes.get("Suspend")
        suspend_value = (
            row[suspend_col].strip() if suspend_col is not None and suspend_col < len(row) and row[suspend_col] else ""
        )
        if suspend_value:
            upper = suspend_value.upper()
            if upper == "NORMAL_PUMPING":
                state = "resume"
            elif "PLGM_PREDICTED_LOW_SG" in upper or "PREDICTED_LOW" in upper:
                state = "predicted_low_suspend"
            elif "SUSPEND" in upper:
                state = "suspend"
            else:
                state = "other"
            smartguard_events.append({"timestamp": iso, "raw_state": suspend_value, "state": state})

    bg_points.sort(key=lambda x: x["timestamp"])
    basal_points.sort(key=lambda x: x["timestamp"])
    bolus_events.sort(key=lambda x: x["timestamp"])
    smartguard_events.sort(key=lambda x: x["timestamp"])

    return {"bg": bg_points, "basal": basal_points, "bolus": bolus_events, "smartguard": smartguard_events}


def _smartguard_summary(activity_points: list[dict], smartguard_events: list[dict]) -> dict:
    if not activity_points:
        return {
            "event_count": 0,
            "predicted_low_suspend_count": 0,
            "suspend_count": 0,
            "resume_count": 0,
            "any_activity": False,
        }

    walk_start = datetime.fromisoformat(activity_points[0]["timestamp_iso"])
    walk_end = datetime.fromisoformat(activity_points[-1]["timestamp_iso"])

    event_count = 0
    predicted_low_suspend_count = 0
    suspend_count = 0
    resume_count = 0

    for event in smartguard_events:
        try:
            ts = datetime.fromisoformat(event["timestamp"])
        except (KeyError, ValueError):
            continue
        if ts < walk_start or ts > walk_end:
            continue

        event_count += 1
        state = event.get("state")
        if state == "predicted_low_suspend":
            predicted_low_suspend_count += 1
        elif state == "suspend":
            suspend_count += 1
        elif state == "resume":
            resume_count += 1

    return {
        "event_count": event_count,
        "predicted_low_suspend_count": predicted_low_suspend_count,
        "suspend_count": suspend_count,
        "resume_count": resume_count,
        "any_activity": event_count > 0,
    }


def _carelink_time_bounds(csv_path: Path) -> tuple[datetime | None, datetime | None]:
    parsed = _parse_carelink_csv(csv_path)
    timestamps: list[datetime] = []
    for series_name in ("bg", "basal", "bolus"):
        for point in parsed[series_name]:
            point_dt = _parse_carelink_datetime(point.get("timestamp"))
            if point_dt is not None:
                timestamps.append(point_dt)

    if timestamps:
        return min(timestamps), max(timestamps)

    try:
        with csv_path.open("r", encoding="utf-8-sig", errors="ignore", newline="") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            values = next(reader, None)
        if not header or not values:
            return None, None

        indexes = {name: idx for idx, name in enumerate(header)}
        start_text = values[indexes["Start Date"]] if "Start Date" in indexes and indexes["Start Date"] < len(values) else None
        end_text = values[indexes["End Date"]] if "End Date" in indexes and indexes["End Date"] < len(values) else None
        return _parse_carelink_datetime(start_text), _parse_carelink_datetime(end_text)
    except Exception:
        return None, None
