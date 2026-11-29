package weather

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func startTestPusher(t *testing.T, cfg PusherConfig) (*Pusher, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	if cfg.InitialBackoff == 0 {
		cfg.InitialBackoff = 10 * time.Millisecond
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = 30 * time.Millisecond
	}
	p, err := NewPusher(cfg, discardLogger())
	if err != nil {
		t.Fatalf("NewPusher: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return p, cancel, done
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, msg)
}

func TestPathEmbeddedWS2000PayloadEndToEnd(t *testing.T) {
	var (
		mu       sync.Mutex
		gotPath  string
		gotBody  string
		gotCType string
	)
	received := make(chan struct{}, 1)

	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotPath = r.URL.Path
		gotBody = string(body)
		gotCType = r.Header.Get("Content-Type")
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		select {
		case received <- struct{}{}:
		default:
		}
	}))
	defer vm.Close()

	p, _, _ := startTestPusher(t, PusherConfig{Endpoint: vm.URL})
	h := NewHandler("HomeStation", p, discardLogger())

	target := "/data/report/PASSKEY=abc&stationtype=AMBWeatherV4.2.9&dateutc=2024-12-08+20%3A17%3A18" +
		"&tempf=72.5&humidity=55&windspeedmph=4.2&windspdmph_avg2m=3.4&windspdmph_avg10m=2.8" +
		"&winddir=180&winddir_avg2m=175&winddir_avg10m=170&windgustmph=8.1&windgustdir=190&maxdailygust=14.3" +
		"&hourlyrainin=0.05&eventrainin=0.12&dailyrainin=0.25&weeklyrainin=0.50&monthlyrainin=1.20&yearlyrainin=12.34" +
		"&baromrelin=29.92&baromabsin=29.50&tempinf=68.4&humidityin=42&uv=3&solarradiation=412.5" +
		"&pm25=6.2&pm25_24h=7.8&aqi_pm25=26&aqi_pm25_24h=32&battout=1&battin=1&batt_25=0" +
		"&temp1f=65.2&humidity1=48&batt1=1&soilhum1=33&battsm1=1"

	req := httptest.NewRequest(http.MethodGet, target, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", rec.Code)
	}

	select {
	case <-received:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for VictoriaMetrics POST")
	}

	mu.Lock()
	defer mu.Unlock()

	if gotPath != "/api/v1/import/prometheus" {
		t.Errorf("POST path = %q, want /api/v1/import/prometheus", gotPath)
	}
	if !strings.HasPrefix(gotCType, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain...", gotCType)
	}

	wantTS := fmt.Sprintf("%d", time.Date(2024, 12, 8, 20, 17, 18, 0, time.UTC).UnixMilli())
	if wantTS != "1733689038000" {
		t.Fatalf("unexpected ts calculation: %s", wantTS)
	}

	wantDew, ok := calculateDewPoint(72.5, 55)
	if !ok {
		t.Fatal("expected valid dew point")
	}
	_ = wantDew

	wantLines := []string{
		`ambientweather_temperature_fahrenheit{sensor="outdoor",station="HomeStation"} 72.5 ` + wantTS,
		`ambientweather_temperature_fahrenheit{sensor="indoor",station="HomeStation"} 68.4 ` + wantTS,
		`ambientweather_temperature_fahrenheit{sensor="feels_like",station="HomeStation"} 72.5 ` + wantTS,
		`ambientweather_temperature_fahrenheit{sensor="1",station="HomeStation"} 65.2 ` + wantTS,
		`ambientweather_temperature_fahrenheit{sensor="dewpoint",station="HomeStation"} `,
		`ambientweather_humidity_percent{sensor="outdoor",station="HomeStation"} 55 ` + wantTS,
		`ambientweather_humidity_percent{sensor="indoor",station="HomeStation"} 42 ` + wantTS,
		`ambientweather_humidity_percent{sensor="1",station="HomeStation"} 48 ` + wantTS,
		`ambientweather_humidity_percent{sensor="soil1",station="HomeStation"} 33 ` + wantTS,
		`ambientweather_barometer_inhg{station="HomeStation",type="relative"} 29.92 ` + wantTS,
		`ambientweather_barometer_inhg{station="HomeStation",type="absolute"} 29.5 ` + wantTS,
		`ambientweather_wind_direction_degrees{station="HomeStation",type="instantaneous"} 180 ` + wantTS,
		`ambientweather_wind_direction_degrees{station="HomeStation",type="avg_2m"} 175 ` + wantTS,
		`ambientweather_wind_direction_degrees{station="HomeStation",type="avg_10m"} 170 ` + wantTS,
		`ambientweather_wind_direction_degrees{station="HomeStation",type="gust"} 190 ` + wantTS,
		`ambientweather_wind_speed_mph{station="HomeStation",type="sustained"} 4.2 ` + wantTS,
		`ambientweather_wind_speed_mph{station="HomeStation",type="avg_2m"} 3.4 ` + wantTS,
		`ambientweather_wind_speed_mph{station="HomeStation",type="avg_10m"} 2.8 ` + wantTS,
		`ambientweather_wind_speed_mph{station="HomeStation",type="gust"} 8.1 ` + wantTS,
		`ambientweather_wind_speed_mph{station="HomeStation",type="max_daily_gust"} 14.3 ` + wantTS,
		`ambientweather_rain_inches{period="event",station="HomeStation"} 0.12 ` + wantTS,
		`ambientweather_rain_inches{period="hourly",station="HomeStation"} 0.05 ` + wantTS,
		`ambientweather_rain_inches{period="daily",station="HomeStation"} 0.25 ` + wantTS,
		`ambientweather_rain_inches{period="weekly",station="HomeStation"} 0.5 ` + wantTS,
		`ambientweather_rain_inches{period="monthly",station="HomeStation"} 1.2 ` + wantTS,
		`ambientweather_rain_inches{period="yearly",station="HomeStation"} 12.34 ` + wantTS,
		`ambientweather_solar_radiation_wm2{station="HomeStation"} 412.5 ` + wantTS,
		`ambientweather_uv_index{station="HomeStation"} 3 ` + wantTS,
		`ambientweather_pm25_ugm3{station="HomeStation",type="instantaneous"} 6.2 ` + wantTS,
		`ambientweather_pm25_ugm3{station="HomeStation",type="avg_24h"} 7.8 ` + wantTS,
		`ambientweather_aqi_pm25{station="HomeStation",type="instantaneous"} 26 ` + wantTS,
		`ambientweather_aqi_pm25{station="HomeStation",type="avg_24h"} 32 ` + wantTS,
		`ambientweather_battery_ok{sensor="outdoor",station="HomeStation"} 1 ` + wantTS,
		`ambientweather_battery_ok{sensor="indoor",station="HomeStation"} 1 ` + wantTS,
		`ambientweather_battery_ok{sensor="pm25",station="HomeStation"} 0 ` + wantTS,
		`ambientweather_battery_ok{sensor="1",station="HomeStation"} 1 ` + wantTS,
		`ambientweather_battery_ok{sensor="soil1",station="HomeStation"} 1 ` + wantTS,
	}
	for _, want := range wantLines {
		if !strings.Contains(gotBody, want) {
			t.Errorf("pushed body missing %q\ngot:\n%s", want, gotBody)
		}
	}
}

func TestStandardQueryWindChillHeatIndexAndFallbackTime(t *testing.T) {
	fixedNow := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	fixedTS := fmt.Sprintf("%d", fixedNow.UnixMilli())

	dec := newDecoder()
	valsCold, err := ExtractValues(httptest.NewRequest(http.MethodGet, "/data/report/?tempf=30%0D%0A&windspeedmph=15%0A&humidity=50", nil))
	if err != nil {
		t.Fatalf("ExtractValues cold: %v", err)
	}
	repCold, err := DecodeReport(dec, valsCold)
	if err != nil {
		t.Fatalf("DecodeReport cold: %v", err)
	}
	coldOut := string(FormatPrometheus("ColdStation", repCold, fixedNow))
	wantFeels := calculateWindChill(30, 15)
	wantLine := fmt.Sprintf(`ambientweather_temperature_fahrenheit{sensor="feels_like",station="ColdStation"} %g %s`, wantFeels, fixedTS)
	if !strings.Contains(coldOut, wantLine) {
		t.Errorf("cold output missing %q:\n%s", wantLine, coldOut)
	}

	valsHot, err := ExtractValues(httptest.NewRequest(http.MethodGet, "/data/report/?tempf=92&humidity=70", nil))
	if err != nil {
		t.Fatalf("ExtractValues hot: %v", err)
	}
	repHot, err := DecodeReport(dec, valsHot)
	if err != nil {
		t.Fatalf("DecodeReport hot: %v", err)
	}
	hotOut := string(FormatPrometheus("HotStation", repHot, fixedNow))
	wantHeat := calculateHeatIndex(92, 70)
	wantHotLine := fmt.Sprintf(`ambientweather_temperature_fahrenheit{sensor="feels_like",station="HotStation"} %g %s`, wantHeat, fixedTS)
	if !strings.Contains(hotOut, wantHotLine) {
		t.Errorf("hot output missing %q:\n%s", wantHotLine, hotOut)
	}
}

func TestZeroValuesAndMissingSensorOmission(t *testing.T) {
	fixedNow := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	ts := fmt.Sprintf("%d", fixedNow.UnixMilli())
	dec := newDecoder()

	vals1, err := ExtractValues(httptest.NewRequest(http.MethodGet, "/data/report/?tempf=0&windspeedmph=0&winddir=0&dailyrainin=0&uv=0", nil))
	if err != nil {
		t.Fatalf("ExtractValues: %v", err)
	}
	rep1, err := DecodeReport(dec, vals1)
	if err != nil {
		t.Fatalf("DecodeReport: %v", err)
	}
	out1 := string(FormatPrometheus("ZeroStation", rep1, fixedNow))
	for _, want := range []string{
		`ambientweather_temperature_fahrenheit{sensor="outdoor",station="ZeroStation"} 0 ` + ts,
		`ambientweather_wind_speed_mph{station="ZeroStation",type="sustained"} 0 ` + ts,
		`ambientweather_wind_direction_degrees{station="ZeroStation",type="instantaneous"} 0 ` + ts,
		`ambientweather_rain_inches{period="daily",station="ZeroStation"} 0 ` + ts,
		`ambientweather_uv_index{station="ZeroStation"} 0 ` + ts,
	} {
		if !strings.Contains(out1, want) {
			t.Errorf("missing expected zero metric %q in:\n%s", want, out1)
		}
	}
	for _, absent := range []string{"ambientweather_pm25_ugm3", "ambientweather_aqi_pm25", "ambientweather_battery_ok", `sensor="1"`} {
		if strings.Contains(out1, absent) {
			t.Errorf("unexpected metric %q in:\n%s", absent, out1)
		}
	}

	// Connected addon sensor followed by a report where it is omitted emits no line on second report.
	valsConn, _ := ExtractValues(httptest.NewRequest(http.MethodGet, "/data/report/?tempf=70&temp1f=65&pm25=5&batt_25=1", nil))
	repConn, _ := DecodeReport(dec, valsConn)
	outConn := string(FormatPrometheus("S", repConn, fixedNow))
	if !strings.Contains(outConn, `sensor="1"`) || !strings.Contains(outConn, `ambientweather_pm25_ugm3`) {
		t.Fatalf("expected connected addon metrics in:\n%s", outConn)
	}

	valsDisc, _ := ExtractValues(httptest.NewRequest(http.MethodGet, "/data/report/?tempf=71", nil))
	repDisc, _ := DecodeReport(dec, valsDisc)
	outDisc := string(FormatPrometheus("S", repDisc, fixedNow))
	for _, absent := range []string{`sensor="1"`, "ambientweather_pm25_ugm3", `sensor="pm25"`} {
		if strings.Contains(outDisc, absent) {
			t.Errorf("disconnected metric %q still emitted:\n%s", absent, outDisc)
		}
	}
}

func TestLabelEscaping(t *testing.T) {
	fixedNow := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	temp := 70.0
	rep := &Report{Temperature: &temp}
	out := string(FormatPrometheus("Home \"Backyard\"\n\\Station", rep, fixedNow))
	want := `station="Home \"Backyard\"\n\\Station"`
	if !strings.Contains(out, want) {
		t.Errorf("expected escaped label %s in:\n%s", want, out)
	}
}

func TestMalformedAndPartialRequests(t *testing.T) {
	var requests atomic.Int32
	var lastBody atomic.Value

	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		lastBody.Store(string(b))
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vm.Close()

	p, _, _ := startTestPusher(t, PusherConfig{Endpoint: vm.URL})
	h := NewHandler("ErrStation", p, discardLogger())

	recEmpty := httptest.NewRecorder()
	h.ServeHTTP(recEmpty, httptest.NewRequest(http.MethodGet, "/data/report/", nil))
	if recEmpty.Code != http.StatusBadRequest {
		t.Fatalf("empty status = %d, want 400", recEmpty.Code)
	}
	if p.Stats().Enqueued != 0 {
		t.Errorf("Enqueued = %d, want 0 for empty request", p.Stats().Enqueued)
	}

	recPartial := httptest.NewRecorder()
	h.ServeHTTP(recPartial, httptest.NewRequest(http.MethodGet, "/data/report/?tempf=70&windspdmph_avg2m=bad", nil))
	if recPartial.Code != http.StatusNoContent {
		t.Fatalf("partial status = %d, want 204", recPartial.Code)
	}

	waitForCondition(t, 2*time.Second, func() bool { return requests.Load() == 1 }, "partial report pushed")
	body, _ := lastBody.Load().(string)
	if !strings.Contains(body, `ambientweather_temperature_fahrenheit{sensor="outdoor",station="ErrStation"} 70 `) {
		t.Errorf("expected valid field tempf=70 in body:\n%s", body)
	}
}

func TestNormalizeVMURLAndAuthHeaders(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "http://vm:8428", want: "http://vm:8428/api/v1/import/prometheus"},
		{in: "http://vm:8428/", want: "http://vm:8428/api/v1/import/prometheus"},
		{in: "https://vm:8428/insert/0/prometheus/api/v1/import/prometheus", want: "https://vm:8428/insert/0/prometheus/api/v1/import/prometheus"},
		{in: "  ", wantErr: true},
		{in: "ftp://vm:8428", wantErr: true},
		{in: "http:///nohost", wantErr: true},
	}
	for _, tc := range cases {
		got, err := NormalizeVMURL(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("NormalizeVMURL(%q) err = %v, wantErr %v", tc.in, err, tc.wantErr)
			continue
		}
		if !tc.wantErr && got != tc.want {
			t.Errorf("NormalizeVMURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	var gotHeaders []string
	var mu sync.Mutex
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotHeaders = append(gotHeaders, r.Header.Get("Authorization"))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vm.Close()

	// Bearer token takes precedence over Basic auth.
	pBearer, err := NewPusher(PusherConfig{
		Endpoint:  vm.URL,
		AuthToken: "secret-token",
		Username:  "ignored-user",
		Password:  "ignored-pass",
	}, discardLogger())
	if err != nil {
		t.Fatalf("NewPusher bearer: %v", err)
	}
	pBearer.Enqueue([]byte("m 1 1000\n"))
	if err := pBearer.Flush(context.Background()); err != nil {
		t.Fatalf("Flush bearer: %v", err)
	}

	pBasic, err := NewPusher(PusherConfig{
		Endpoint: vm.URL,
		Username: "alice",
		Password: "pw",
	}, discardLogger())
	if err != nil {
		t.Fatalf("NewPusher basic: %v", err)
	}
	pBasic.Enqueue([]byte("m 2 2000\n"))
	if err := pBasic.Flush(context.Background()); err != nil {
		t.Fatalf("Flush basic: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(gotHeaders) != 2 {
		t.Fatalf("got %d requests, want 2", len(gotHeaders))
	}
	if gotHeaders[0] != "Bearer secret-token" {
		t.Errorf("bearer auth header = %q, want %q", gotHeaders[0], "Bearer secret-token")
	}
	wantBasic := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:pw"))
	if gotHeaders[1] != wantBasic {
		t.Errorf("basic auth header = %q, want %q", gotHeaders[1], wantBasic)
	}
}

func TestRetryOnTransient503AndBatchCoalescing(t *testing.T) {
	var (
		attempts atomic.Int32
		mu       sync.Mutex
		bodies   []string
	)
	var p *Pusher

	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n := attempts.Add(1)
		if n == 1 {
			p.Enqueue([]byte("m 2 2000\n"))
			p.Enqueue([]byte("m 3 3000\n"))
		}
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("busy"))
			return
		}
		mu.Lock()
		bodies = append(bodies, string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vm.Close()

	var err error
	p, err = NewPusher(PusherConfig{
		Endpoint:       vm.URL,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
	}, discardLogger())
	if err != nil {
		t.Fatalf("NewPusher: %v", err)
	}

	p.Enqueue([]byte("m 1 1000\n"))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	waitForCondition(t, 2*time.Second, func() bool {
		st := p.Stats()
		return st.Pushed == 3 && st.QueueLen == 0
	}, "all 3 reports coalesced and pushed after retries")

	st := p.Stats()
	if st.FailedBatches < 2 {
		t.Errorf("FailedBatches = %d, want >= 2", st.FailedBatches)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 1 {
		t.Fatalf("got %d successful bodies, want 1 coalesced batch", len(bodies))
	}
	want := "m 1 1000\nm 2 2000\nm 3 3000\n"
	if bodies[0] != want {
		t.Errorf("coalesced body = %q, want %q", bodies[0], want)
	}
}

func TestBoundedQueueEvictionAndInFlightAckSafety(t *testing.T) {
	// Part A: FIFO eviction when full before flush.
	var delivered []string
	var mu sync.Mutex

	vmA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		delivered = append(delivered, string(b))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vmA.Close()

	pA, err := NewPusher(PusherConfig{
		Endpoint:     vmA.URL,
		QueueSize:    3,
		MaxBatchSize: 10,
	}, discardLogger())
	if err != nil {
		t.Fatalf("NewPusher pA: %v", err)
	}

	for i := 1; i <= 5; i++ {
		evicted := pA.Enqueue([]byte(fmt.Sprintf("m %d %d000\n", i, i)))
		if (i <= 3 && evicted) || (i > 3 && !evicted) {
			t.Errorf("enqueue %d evicted = %v", i, evicted)
		}
	}
	if err := pA.Flush(context.Background()); err != nil {
		t.Fatalf("Flush pA: %v", err)
	}
	stA := pA.Stats()
	if stA.Dropped != 2 || stA.Pushed != 3 || stA.QueueLen != 0 || stA.Enqueued != 5 {
		t.Errorf("unexpected pA stats: %+v", stA)
	}
	mu.Lock()
	if len(delivered) != 1 || delivered[0] != "m 3 3000\nm 4 4000\nm 5 5000\n" {
		t.Errorf("pA delivered = %v", delivered)
	}
	mu.Unlock()

	// Part B: Evicting while batch [1,2,3] is in flight must NOT drop item 4 when ackUpTo runs.
	inFlightStarted := make(chan struct{})
	releaseInFlight := make(chan struct{})
	var reqCount atomic.Int32
	var muB sync.Mutex
	var bodiesB []string

	vmB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		n := reqCount.Add(1)
		if n == 1 {
			close(inFlightStarted)
			<-releaseInFlight
		}
		muB.Lock()
		bodiesB = append(bodiesB, string(b))
		muB.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vmB.Close()

	pB, err := NewPusher(PusherConfig{
		Endpoint:       vmB.URL,
		QueueSize:      3,
		MaxBatchSize:   10,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     20 * time.Millisecond,
	}, discardLogger())
	if err != nil {
		t.Fatalf("NewPusher pB: %v", err)
	}

	pB.Enqueue([]byte("m 1 1000\n"))
	pB.Enqueue([]byte("m 2 2000\n"))
	pB.Enqueue([]byte("m 3 3000\n"))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		pB.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	<-inFlightStarted
	if evicted := pB.Enqueue([]byte("m 4 4000\n")); !evicted {
		t.Error("expected item 4 to evict item 1 while batch in flight")
	}
	close(releaseInFlight)

	waitForCondition(t, 2*time.Second, func() bool {
		st := pB.Stats()
		return st.QueueLen == 0 && reqCount.Load() >= 2
	}, "item 4 pushed on subsequent POST")

	stB := pB.Stats()
	if stB.Enqueued != 4 || stB.Dropped != 1 || stB.Pushed != 3 || stB.QueueLen != 0 {
		t.Errorf("unexpected pB stats (invariant Enqueued == QueueLen+Pushed+Dropped): %+v", stB)
	}

	muB.Lock()
	defer muB.Unlock()
	if len(bodiesB) != 2 || bodiesB[1] != "m 4 4000\n" {
		t.Errorf("pB bodies = %v, want second POST to carry item 4", bodiesB)
	}
}

func TestPermanent400PayloadDrop(t *testing.T) {
	var attempts atomic.Int32
	var accepted atomic.Value

	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("bad line"))
			return
		}
		accepted.Store(string(b))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vm.Close()

	p, _, _ := startTestPusher(t, PusherConfig{Endpoint: vm.URL})
	p.Enqueue([]byte("bad_payload\n"))

	waitForCondition(t, 2*time.Second, func() bool {
		st := p.Stats()
		return st.Dropped == 1 && st.QueueLen == 0
	}, "bad batch dropped")

	p.Enqueue([]byte("good 1 1000\n"))
	waitForCondition(t, 2*time.Second, func() bool {
		return p.Stats().Pushed == 1
	}, "good batch pushed after permanent 400 drop")

	got, _ := accepted.Load().(string)
	if got != "good 1 1000\n" {
		t.Errorf("accepted body = %q, want %q", got, "good 1 1000\n")
	}
}

func TestFlushOnShutdown(t *testing.T) {
	var mu sync.Mutex
	var got string

	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		got += string(b)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vm.Close()

	p, err := NewPusher(PusherConfig{
		Endpoint:     vm.URL,
		MaxBatchSize: 2,
	}, discardLogger())
	if err != nil {
		t.Fatalf("NewPusher: %v", err)
	}

	p.Enqueue([]byte("a 1 1000\n"))
	p.Enqueue([]byte("b 2 2000\n"))
	p.Enqueue([]byte("c 3 3000\n"))

	if err := p.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	st := p.Stats()
	if st.QueueLen != 0 || st.Pushed != 3 {
		t.Errorf("unexpected stats after Flush: %+v", st)
	}
	mu.Lock()
	defer mu.Unlock()
	if got != "a 1 1000\nb 2 2000\nc 3 3000\n" {
		t.Errorf("flushed body = %q", got)
	}
}

func TestConcurrentHandlerAndPusher(t *testing.T) {
	var reqCount atomic.Int32
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if reqCount.Add(1)%5 == 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vm.Close()

	p, _, _ := startTestPusher(t, PusherConfig{
		Endpoint:       vm.URL,
		QueueSize:      500,
		InitialBackoff: 5 * time.Millisecond,
		MaxBackoff:     15 * time.Millisecond,
	})
	h := NewHandler("ConcurrentStation", p, discardLogger())

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				target := "/data/report/PASSKEY=xyz&dateutc=now&tempf=72.1&humidity=50&windspeedmph=3.5&windspdmph_avg2m=2.7&temp1f=65.0&batt1=1"
				if idx%2 == 0 {
					target = "/data/report/?tempf=73.2&humidity=48&windspeedmph=4.1&windspdmph_avg2m=3.1&pm25=5.4&batt_25=1"
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
				if rec.Code != http.StatusNoContent {
					t.Errorf("status = %d, want 204", rec.Code)
				}
			}
		}(i)
	}
	wg.Wait()

	waitForCondition(t, 5*time.Second, func() bool {
		st := p.Stats()
		return st.Enqueued == 200 && st.QueueLen == 0 && st.Pushed == 200
	}, "all 200 concurrent reports drained")
}
