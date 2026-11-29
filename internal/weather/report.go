package weather

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/schema"
)

const (
	reportPathPrefix = "/data/report/"
	maxAddonChannels = 10
)

// Report holds a decoded observation payload from an Ambient Weather station.
// Pointer fields distinguish omitted/disconnected sensors (nil) from valid zero readings.
type Report struct {
	Timestamp *time.Time `schema:"dateutc"`

	WindDirection       *float64 `schema:"winddir"`
	WindDirectionAvg2m  *float64 `schema:"winddir_avg2m"`
	WindDirectionAvg10m *float64 `schema:"winddir_avg10m"`
	WindGustDir         *float64 `schema:"windgustdir"`
	WindSpeed           *float64 `schema:"windspeedmph"`
	WindSpeedAvg2m      *float64 `schema:"windspdmph_avg2m"`
	WindSpeedAvg10m     *float64 `schema:"windspdmph_avg10m"`
	WindGust            *float64 `schema:"windgustmph"`
	WindGustMaxDaily    *float64 `schema:"maxdailygust"`

	Temperature    *float64 `schema:"tempf"`
	Humidity       *float64 `schema:"humidity"`
	IndoorTemp     *float64 `schema:"tempinf"`
	IndoorHumidity *float64 `schema:"humidityin"`

	RainEvent   *float64 `schema:"eventrainin"`
	RainHourly  *float64 `schema:"hourlyrainin"`
	RainDaily   *float64 `schema:"dailyrainin"`
	RainWeekly  *float64 `schema:"weeklyrainin"`
	RainMonthly *float64 `schema:"monthlyrainin"`
	RainYearly  *float64 `schema:"yearlyrainin"`

	PressureRelative *float64 `schema:"baromrelin"`
	PressureAbsolute *float64 `schema:"baromabsin"`

	UV             *float64 `schema:"uv"`
	SolarRadiation *float64 `schema:"solarradiation"`

	PM25       *float64 `schema:"pm25"`
	PM25Avg24h *float64 `schema:"pm25_24h"`
	AQI        *float64 `schema:"aqi_pm25"`
	AQIAvg24h  *float64 `schema:"aqi_pm25_24h"`

	// Ambient Weather reports 1 = OK, 0 = low battery.
	BatteryOutdoorOK *bool `schema:"battout"`
	BatteryIndoorOK  *bool `schema:"battin"`
	BatteryPM25OK    *bool `schema:"batt_25"`

	// Multi-channel addon sensors (1..10), populated manually from query values.
	ChannelTemp      map[int]float64 `schema:"-"`
	ChannelHumidity  map[int]float64 `schema:"-"`
	ChannelBatteryOK map[int]bool    `schema:"-"`
	SoilHumidity     map[int]float64 `schema:"-"`
	SoilBatteryOK    map[int]bool    `schema:"-"`
}

func newDecoder() *schema.Decoder {
	dec := schema.NewDecoder()
	dec.IgnoreUnknownKeys(true)
	dec.RegisterConverter(time.Time{}, parseDateUTC)
	return dec
}

func parseDateUTC(value string) reflect.Value {
	trimmed := strings.TrimSpace(value)
	if strings.EqualFold(trimmed, "now") {
		return reflect.ValueOf(time.Now().UTC())
	}
	v, err := time.Parse("2006-01-02 15:04:05", trimmed)
	if err != nil {
		return reflect.Value{}
	}
	return reflect.ValueOf(v)
}

// ExtractValues extracts and sanitizes weather report parameters from an incoming
// HTTP request, supporting both standard query strings and path-embedded queries.
func ExtractValues(r *http.Request) (url.Values, error) {
	raw := r.URL.RawQuery
	if raw == "" {
		raw = strings.TrimPrefix(r.URL.Path, reportPathPrefix)
		raw = strings.TrimLeft(raw, "?&")
	}
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("empty weather report query")
	}

	parsed, err := url.ParseQuery(raw)
	if err != nil {
		return nil, fmt.Errorf("parse weather report query: %w", err)
	}

	cleaned := make(url.Values, len(parsed))
	for k, vals := range parsed {
		for _, v := range vals {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				cleaned.Add(k, trimmed)
			}
		}
	}
	return cleaned, nil
}

// DecodeReport decodes sanitized query values into a Report, collecting any field
// or addon-channel parse errors without discarding other valid fields.
func DecodeReport(dec *schema.Decoder, values url.Values) (*Report, error) {
	var report Report
	var errs []error

	if err := dec.Decode(&report, values); err != nil {
		errs = append(errs, err)
	}

	for i := 1; i <= maxAddonChannels; i++ {
		if v, ok, err := parseOptionalFloat(values, fmt.Sprintf("temp%df", i)); err != nil {
			errs = append(errs, err)
		} else if ok {
			if report.ChannelTemp == nil {
				report.ChannelTemp = make(map[int]float64)
			}
			report.ChannelTemp[i] = v
		}

		if v, ok, err := parseOptionalFloat(values, fmt.Sprintf("humidity%d", i)); err != nil {
			errs = append(errs, err)
		} else if ok {
			if report.ChannelHumidity == nil {
				report.ChannelHumidity = make(map[int]float64)
			}
			report.ChannelHumidity[i] = v
		}

		if v, ok, err := parseOptionalBool(values, fmt.Sprintf("batt%d", i)); err != nil {
			errs = append(errs, err)
		} else if ok {
			if report.ChannelBatteryOK == nil {
				report.ChannelBatteryOK = make(map[int]bool)
			}
			report.ChannelBatteryOK[i] = v
		}

		if v, ok, err := parseOptionalFloat(values, fmt.Sprintf("soilhum%d", i)); err != nil {
			errs = append(errs, err)
		} else if ok {
			if report.SoilHumidity == nil {
				report.SoilHumidity = make(map[int]float64)
			}
			report.SoilHumidity[i] = v
		}

		if v, ok, err := parseOptionalBool(values, fmt.Sprintf("battsm%d", i)); err != nil {
			errs = append(errs, err)
		} else if ok {
			if report.SoilBatteryOK == nil {
				report.SoilBatteryOK = make(map[int]bool)
			}
			report.SoilBatteryOK[i] = v
		}
	}

	return &report, errors.Join(errs...)
}

func parseOptionalFloat(values url.Values, key string) (float64, bool, error) {
	raw := strings.TrimSpace(values.Get(key))
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, false, fmt.Errorf("invalid float for %s (%q): %w", key, raw, err)
	}
	return v, true, nil
}

func parseOptionalBool(values url.Values, key string) (bool, bool, error) {
	raw := strings.TrimSpace(values.Get(key))
	if raw == "" {
		return false, false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, false, fmt.Errorf("invalid bool for %s (%q): %w", key, raw, err)
	}
	return v, true, nil
}

func calculateWindChill(tempF, windSpeedMph float64) float64 {
	if tempF > 40 || windSpeedMph < 5 {
		return tempF
	}
	windExp := math.Pow(windSpeedMph, 0.16)
	return 35.74 + (0.6215 * tempF) - (35.75 * windExp) + (0.4275 * tempF * windExp)
}

// calculateHeatIndex computes the NOAA Rothfusz heat index in degrees Fahrenheit.
// Source: https://www.wpc.ncep.noaa.gov/html/heatindex_equation.shtml
func calculateHeatIndex(tempF, rh float64) float64 {
	if tempF < 80 {
		return tempF
	}
	simpleHI := 0.5 * (tempF + 61 + ((tempF - 68) * 1.2) + (rh * .094))
	if simpleHI < 80 {
		return simpleHI
	}
	hi := -42.379 +
		2.04901523*tempF +
		10.14333127*rh -
		.22475541*tempF*rh -
		.00683783*tempF*tempF -
		.05481717*rh*rh +
		.00122874*tempF*tempF*rh +
		.00085282*tempF*rh*rh -
		.00000199*tempF*tempF*rh*rh
	if rh < 13 && tempF >= 80 && tempF <= 112 {
		hi -= ((13 - rh) / 4) * math.Sqrt((17-math.Abs(tempF-95))/17)
	} else if rh > 85 && tempF >= 80 && tempF <= 87 {
		hi += ((rh - 85) / 10) * ((87 - tempF) / 5)
	}
	return hi
}

func calculateDewPoint(tempF, rh float64) (float64, bool) {
	if rh <= 0 || rh > 100 {
		return 0, false
	}
	const (
		a = 17.625
		b = 243.04
	)
	t := (tempF - 32) * 5 / 9
	alpha := math.Log(rh/100) + ((a * t) / (b + t))
	return (b * alpha / (a - alpha) * 9 / 5) + 32, true
}
