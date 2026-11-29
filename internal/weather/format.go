package weather

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"time"
)

type labelPair struct {
	key   string
	value string
}

var labelEscaper = strings.NewReplacer(
	`\`, `\\`,
	`"`, `\"`,
	"\n", `\n`,
)

// FormatPrometheus renders a decoded weather Report in Prometheus text exposition
// format with explicit millisecond timestamps for VictoriaMetrics /api/v1/import/prometheus.
func FormatPrometheus(stationName string, r *Report, now time.Time) []byte {
	if r == nil {
		return nil
	}

	ts := now
	if r.Timestamp != nil && !r.Timestamp.IsZero() {
		ts = *r.Timestamp
	}
	if ts.IsZero() {
		ts = time.Now()
	}
	tsMs := ts.UTC().UnixMilli()

	var buf bytes.Buffer

	writeFloat(&buf, "ambientweather_temperature_fahrenheit", r.Temperature, tsMs,
		labelPair{"sensor", "outdoor"}, labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_temperature_fahrenheit", r.IndoorTemp, tsMs,
		labelPair{"sensor", "indoor"}, labelPair{"station", stationName})

	if r.Temperature != nil {
		feelsLike := *r.Temperature
		if r.WindSpeed != nil && *r.Temperature <= 40 {
			feelsLike = calculateWindChill(*r.Temperature, *r.WindSpeed)
		}
		if r.Humidity != nil {
			if dp, ok := calculateDewPoint(*r.Temperature, *r.Humidity); ok {
				writeMetric(&buf, "ambientweather_temperature_fahrenheit", dp, tsMs,
					labelPair{"sensor", "dewpoint"}, labelPair{"station", stationName})
			}
			if *r.Temperature >= 80 {
				feelsLike = calculateHeatIndex(*r.Temperature, *r.Humidity)
			}
		}
		writeMetric(&buf, "ambientweather_temperature_fahrenheit", feelsLike, tsMs,
			labelPair{"sensor", "feels_like"}, labelPair{"station", stationName})
	}

	for i := 1; i <= maxAddonChannels; i++ {
		if temp, ok := r.ChannelTemp[i]; ok {
			writeMetric(&buf, "ambientweather_temperature_fahrenheit", temp, tsMs,
				labelPair{"sensor", strconv.Itoa(i)}, labelPair{"station", stationName})
		}
	}

	writeFloat(&buf, "ambientweather_humidity_percent", r.Humidity, tsMs,
		labelPair{"sensor", "outdoor"}, labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_humidity_percent", r.IndoorHumidity, tsMs,
		labelPair{"sensor", "indoor"}, labelPair{"station", stationName})

	for i := 1; i <= maxAddonChannels; i++ {
		iStr := strconv.Itoa(i)
		if hum, ok := r.ChannelHumidity[i]; ok {
			writeMetric(&buf, "ambientweather_humidity_percent", hum, tsMs,
				labelPair{"sensor", iStr}, labelPair{"station", stationName})
		}
		if soilHum, ok := r.SoilHumidity[i]; ok {
			writeMetric(&buf, "ambientweather_humidity_percent", soilHum, tsMs,
				labelPair{"sensor", "soil" + iStr}, labelPair{"station", stationName})
		}
	}

	writeFloat(&buf, "ambientweather_barometer_inhg", r.PressureRelative, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "relative"})
	writeFloat(&buf, "ambientweather_barometer_inhg", r.PressureAbsolute, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "absolute"})

	writeFloat(&buf, "ambientweather_wind_direction_degrees", r.WindDirection, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "instantaneous"})
	writeFloat(&buf, "ambientweather_wind_direction_degrees", r.WindDirectionAvg2m, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "avg_2m"})
	writeFloat(&buf, "ambientweather_wind_direction_degrees", r.WindDirectionAvg10m, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "avg_10m"})
	writeFloat(&buf, "ambientweather_wind_direction_degrees", r.WindGustDir, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "gust"})

	writeFloat(&buf, "ambientweather_wind_speed_mph", r.WindSpeed, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "sustained"})
	writeFloat(&buf, "ambientweather_wind_speed_mph", r.WindSpeedAvg2m, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "avg_2m"})
	writeFloat(&buf, "ambientweather_wind_speed_mph", r.WindSpeedAvg10m, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "avg_10m"})
	writeFloat(&buf, "ambientweather_wind_speed_mph", r.WindGust, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "gust"})
	writeFloat(&buf, "ambientweather_wind_speed_mph", r.WindGustMaxDaily, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "max_daily_gust"})

	writeFloat(&buf, "ambientweather_rain_inches", r.RainEvent, tsMs,
		labelPair{"period", "event"}, labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_rain_inches", r.RainHourly, tsMs,
		labelPair{"period", "hourly"}, labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_rain_inches", r.RainDaily, tsMs,
		labelPair{"period", "daily"}, labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_rain_inches", r.RainWeekly, tsMs,
		labelPair{"period", "weekly"}, labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_rain_inches", r.RainMonthly, tsMs,
		labelPair{"period", "monthly"}, labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_rain_inches", r.RainYearly, tsMs,
		labelPair{"period", "yearly"}, labelPair{"station", stationName})

	writeFloat(&buf, "ambientweather_solar_radiation_wm2", r.SolarRadiation, tsMs,
		labelPair{"station", stationName})
	writeFloat(&buf, "ambientweather_uv_index", r.UV, tsMs,
		labelPair{"station", stationName})

	writeFloat(&buf, "ambientweather_pm25_ugm3", r.PM25, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "instantaneous"})
	writeFloat(&buf, "ambientweather_pm25_ugm3", r.PM25Avg24h, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "avg_24h"})

	writeFloat(&buf, "ambientweather_aqi_pm25", r.AQI, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "instantaneous"})
	writeFloat(&buf, "ambientweather_aqi_pm25", r.AQIAvg24h, tsMs,
		labelPair{"station", stationName}, labelPair{"type", "avg_24h"})

	writeBool(&buf, "ambientweather_battery_ok", r.BatteryOutdoorOK, tsMs,
		labelPair{"sensor", "outdoor"}, labelPair{"station", stationName})
	writeBool(&buf, "ambientweather_battery_ok", r.BatteryIndoorOK, tsMs,
		labelPair{"sensor", "indoor"}, labelPair{"station", stationName})
	writeBool(&buf, "ambientweather_battery_ok", r.BatteryPM25OK, tsMs,
		labelPair{"sensor", "pm25"}, labelPair{"station", stationName})

	for i := 1; i <= maxAddonChannels; i++ {
		iStr := strconv.Itoa(i)
		if battOK, ok := r.ChannelBatteryOK[i]; ok {
			writeMetric(&buf, "ambientweather_battery_ok", boolToFloat(battOK), tsMs,
				labelPair{"sensor", iStr}, labelPair{"station", stationName})
		}
		if soilBattOK, ok := r.SoilBatteryOK[i]; ok {
			writeMetric(&buf, "ambientweather_battery_ok", boolToFloat(soilBattOK), tsMs,
				labelPair{"sensor", "soil" + iStr}, labelPair{"station", stationName})
		}
	}

	if buf.Len() == 0 {
		return nil
	}
	return buf.Bytes()
}

func writeFloat(buf *bytes.Buffer, name string, val *float64, tsMs int64, labels ...labelPair) {
	if val == nil {
		return
	}
	writeMetric(buf, name, *val, tsMs, labels...)
}

func writeBool(buf *bytes.Buffer, name string, val *bool, tsMs int64, labels ...labelPair) {
	if val == nil {
		return
	}
	writeMetric(buf, name, boolToFloat(*val), tsMs, labels...)
}

func writeMetric(buf *bytes.Buffer, name string, val float64, tsMs int64, labels ...labelPair) {
	if math.IsNaN(val) || math.IsInf(val, 0) {
		return
	}
	buf.WriteString(name)
	if len(labels) > 0 {
		buf.WriteByte('{')
		for i, lp := range labels {
			if i > 0 {
				buf.WriteByte(',')
			}
			buf.WriteString(lp.key)
			buf.WriteString(`="`)
			buf.WriteString(labelEscaper.Replace(lp.value))
			buf.WriteByte('"')
		}
		buf.WriteByte('}')
	}
	buf.WriteByte(' ')
	buf.WriteString(strconv.FormatFloat(val, 'g', -1, 64))
	buf.WriteByte(' ')
	buf.WriteString(strconv.FormatInt(tsMs, 10))
	buf.WriteByte('\n')
}

func boolToFloat(v bool) float64 {
	if v {
		return 1
	}
	return 0
}
