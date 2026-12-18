package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Config struct {
	ListenPort             int      `json:"listen_port"`
	BinanceAPI             string   `json:"binance_api"`
	MaxRequestsPerMinute   int      `json:"max_requests_per_minute"`
	EnableWhitelist        bool     `json:"enable_whitelist"`
	WhitelistIPs           []string `json:"whitelist_ips"`
	DefaultInterval        string   `json:"default_interval"`
	DefaultLimit           int      `json:"default_limit"`
	CleanupIntervalSeconds int      `json:"cleanup_interval_seconds"`
}

type kline_v1 struct {
	DateStr     string `json:"date_str"`
	Open        string `json:"open"`
	Close       string `json:"close"`
	High        string `json:"high"`
	Low         string `json:"low"`
	Amo         string `json:"amo"`
	DataTime    string `json:"data_time"`
	OpenTime    string `json:"open_time"`
	CloseTime   string `json:"close_time"`
	AmoPrice    string `json:"amo_price"`
	AmoNum      string `json:"amo_num"`
	AmoBuy      string `json:"amo_buy"`
	AmoBuyPrice string `json:"amo_buy_price"`
	Unknown     string `json:"unknown"`
	Marker      string `json:"marker"`
}

type AppState struct {
	Config    Config
	Client    *http.Client
	Whitelist map[string]bool
	Limiter   *RateLimiter
}

type RateLimiter struct {
	mu       sync.Mutex
	requests map[string][]time.Time
}

func NewRateLimiter() *RateLimiter {
	return &RateLimiter{requests: make(map[string][]time.Time)}
}

func (r *RateLimiter) Allow(ip string, max int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	window := time.Minute
	list := r.requests[ip]
	var fresh []time.Time
	for _, t := range list {
		if now.Sub(t) < window {
			fresh = append(fresh, t)
		}
	}
	if len(fresh) >= max {
		r.requests[ip] = fresh
		return false
	}
	fresh = append(fresh, now)
	r.requests[ip] = fresh
	return true
}

// Cleanup 删除所有时间戳已过期的 IP key，防止内存无限增长
func (r *RateLimiter) Cleanup() {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	window := time.Minute
	for ip, list := range r.requests {
		var fresh []time.Time
		for _, t := range list {
			if now.Sub(t) < window {
				fresh = append(fresh, t)
			}
		}
		if len(fresh) == 0 {
			delete(r.requests, ip)
		} else {
			r.requests[ip] = fresh
		}
	}
}

func convertToMarker(open, close string) string {
	o, _ := strconv.ParseFloat(open, 64)
	c, _ := strconv.ParseFloat(close, 64)
	diff := c - o
	if abs(diff) < 1e-8 {
		return "F"
	}
	if diff > 0 {
		return "U"
	}
	return "D"
}

func abs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

func loadConfig() Config {
	data, err := os.ReadFile("config.json")
	if err != nil {
		log.Fatal("读取 config.json 失败:", err)
	}
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		log.Fatal("解析 config.json 失败:", err)
	}
	if cfg.DefaultInterval == "" {
		cfg.DefaultInterval = "1m"
	}
	if cfg.DefaultLimit <= 0 {
		cfg.DefaultLimit = 50
	}
	if cfg.CleanupIntervalSeconds <= 0 {
		cfg.CleanupIntervalSeconds = 60
	}
	return cfg
}

func toCleanString(v interface{}) string {
	switch val := v.(type) {
	case float64:
		return strconv.FormatFloat(val, 'f', 0, 64)
	case string:
		return val
	case json.Number:
		return val.String()
	default:
		return fmt.Sprint(v)
	}
}

// getRealIP 支持反向代理：若 RemoteAddr 是回环地址，则尝试读取 X-Forwarded-For / X-Real-IP
func getRealIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return host
	}
	// 回环地址，尝试代理头
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		parts := strings.Split(xff, ",")
		if real := strings.TrimSpace(parts[0]); real != "" {
			return real
		}
	}
	if real := r.Header.Get("X-Real-IP"); real != "" {
		return strings.TrimSpace(real)
	}
	return host
}

func (s *AppState) klineHandler(w http.ResponseWriter, r *http.Request) {
	ip := getRealIP(r)
	if s.Config.EnableWhitelist && !s.Whitelist[ip] {
		http.Error(w, "IP not in whitelist", http.StatusForbidden)
		return
	}
	if !s.Limiter.Allow(ip, s.Config.MaxRequestsPerMinute) {
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	q := r.URL.Query()
	symbol := strings.ToUpper(q.Get("symbol"))
	interval := q.Get("interval")
	if interval == "" {
		interval = s.Config.DefaultInterval
	}
	limitStr := q.Get("limit")
	limit := s.Config.DefaultLimit
	if limitStr != "" {
		if n, err := strconv.Atoi(limitStr); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 1000 {
		limit = 1000
	}
	startTime := q.Get("startTime")
	endTime := q.Get("endTime")

	if symbol == "" {
		http.Error(w, "symbol required", http.StatusBadRequest)
		return
	}

	base := strings.TrimRight(s.Config.BinanceAPI, "/")
	url := fmt.Sprintf("%s/api/v3/uiKlines?symbol=%s&interval=%s&limit=%d", base, symbol, interval, limit)
	if startTime != "" {
		url += "&startTime=" + startTime
	}
	if endTime != "" {
		url += "&endTime=" + endTime
	}

	resp, err := s.Client.Get(url)
	if err != nil {
		log.Printf("binance request failed: %v", err)
		http.Error(w, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	// 限制响应体最大 4 MiB
	limited := io.LimitReader(resp.Body, 4<<20)
	body, err := io.ReadAll(limited)
	if err != nil {
		log.Printf("read body failed: %v", err)
		http.Error(w, "upstream read failed", http.StatusBadGateway)
		return
	}
	// 检查是否被截断
	if len(body) == 4<<20 {
		var extra [1]byte
		if n, _ := resp.Body.Read(extra[:]); n > 0 {
			log.Printf("binance response exceeded 4MiB limit")
			http.Error(w, "upstream response too large", http.StatusBadGateway)
			return
		}
	}

	if resp.StatusCode != 200 {
		snippet := string(body)
		if len(snippet) > 200 {
			snippet = snippet[:200]
		}
		log.Printf("binance non-200 status=%d body=%s", resp.StatusCode, snippet)
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}

	var raw [][]interface{}
	if err := json.Unmarshal(body, &raw); err != nil {
		log.Printf("invalid json from binance: %v", err)
		http.Error(w, "invalid upstream response", http.StatusBadGateway)
		return
	}

	var list []kline_v1
	var markers []string
	for _, item := range raw {
		if len(item) < 12 {
			continue
		}
		k := kline_v1{
			OpenTime:    toCleanString(item[0]),
			Open:        toCleanString(item[1]),
			High:        toCleanString(item[2]),
			Low:         toCleanString(item[3]),
			Close:       toCleanString(item[4]),
			Amo:         toCleanString(item[5]),
			CloseTime:   toCleanString(item[6]),
			AmoPrice:    toCleanString(item[7]),
			AmoNum:      toCleanString(item[8]),
			AmoBuy:      toCleanString(item[9]),
			AmoBuyPrice: toCleanString(item[10]),
			Unknown:     toCleanString(item[11]),
			DateStr:     toCleanString(item[0]),
		}
		if ts, err := strconv.ParseInt(k.OpenTime, 10, 64); err == nil {
			t := time.UnixMilli(ts).UTC()
			k.DataTime = t.Format("2006-01-02 15:04:05")
			k.DateStr = t.Format("20060102150405")
		}
		k.Marker = convertToMarker(k.Open, k.Close)
		markers = append(markers, k.Marker)
		list = append(list, k)
	}

	result := map[string]interface{}{
		"symbol":   symbol,
		"interval": interval,
		"limit":    limit,
		"count":    len(list),
		"markers":  strings.Join(markers, ""),
		"legend":   "U=Up (Bullish), D=Down (Bearish), F=Flat",
		"data":     list,
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func main() {
	cfg := loadConfig()
	whitelist := make(map[string]bool)
	for _, ip := range cfg.WhitelistIPs {
		whitelist[ip] = true
	}

	state := &AppState{
		Config:    cfg,
		Client:    &http.Client{Timeout: 10 * time.Second},
		Whitelist: whitelist,
		Limiter:   NewRateLimiter(),
	}

	// 定时清理过期 IP
	go func() {
		ticker := time.NewTicker(time.Duration(cfg.CleanupIntervalSeconds) * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			state.Limiter.Cleanup()
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		http.Redirect(w, r, "/kline", http.StatusFound)
	})
	mux.HandleFunc("/kline", state.klineHandler)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"status":"ok"}`))
	})

	addr := fmt.Sprintf(":%d", cfg.ListenPort)
	exampleURL := fmt.Sprintf("http://127.0.0.1:%d/kline?symbol=BTCUSDT&interval=15m&limit=100", cfg.ListenPort)

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       90 * time.Second,
		MaxHeaderBytes:    32 << 10,
	}

	log.Printf("Listening on http://0.0.0.0%s", addr)
	log.Printf("Default interval=%s, limit=%d", cfg.DefaultInterval, cfg.DefaultLimit)
	log.Printf("Whitelist enabled: %v, max/min: %d", cfg.EnableWhitelist, cfg.MaxRequestsPerMinute)
	log.Printf("Cleanup interval: %ds", cfg.CleanupIntervalSeconds)
	log.Printf("Usage examples: %s", exampleURL)
	log.Fatal(srv.ListenAndServe())
}
