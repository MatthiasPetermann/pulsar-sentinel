// main.go
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

//
// ================================
// CLI FLAGS (flag, not Cobra)
// ================================
// Mirrors the Rust clap config.
//

var (
	// Required
	flagPriority int

	// Ports
	flagPort     int
	flagHTTPPort int

	// Durations
	flagHeartbeatInterval time.Duration
	flagTimeout           time.Duration
	flagGracePeriod       time.Duration
	flagFencingCooldown   time.Duration

	// Misc
	flagQuorumSize int
	flagDebug      bool
	flagMulticast  string
	flagHealthURL  string
)

func init() {
	flag.IntVar(&flagPriority, "priority", -1, "Node priority (1 = highest) [REQUIRED]")
	flag.IntVar(&flagPort, "port", 3001, "UDP port for heartbeats")
	flag.IntVar(&flagHTTPPort, "http-port", 3000, "HTTP port for metrics & root health endpoint")

	flag.DurationVar(&flagHeartbeatInterval, "heartbeat-interval", 5*time.Second, "Interval between heartbeats")
	flag.DurationVar(&flagTimeout, "timeout", 15*time.Second, "Max age of a heartbeat before node considered dead")
	flag.DurationVar(&flagGracePeriod, "grace-period", 20*time.Second, "How long a failure must persist before fencing")
	flag.DurationVar(&flagFencingCooldown, "fencing-cooldown", 60*time.Second, "Cooldown between fencing actions")

	flag.IntVar(&flagQuorumSize, "quorum-size", 2, "Minimum healthy nodes required per group")
	flag.BoolVar(&flagDebug, "debug", false, "Enable debug logging")

	flag.StringVar(&flagMulticast, "multicast", "", "Multicast group (e.g. 239.0.0.1). If empty, broadcast is used")
	flag.StringVar(&flagHealthURL, "healthcheck", "http://localhost:8080/admin/v2/brokers/health", "Healthcheck URL (default: Pulsar broker health endpoint)")
}

//
// ================================
// Cluster Message Structures
// ================================
//

type Message struct {
	Type string        `json:"type"`
	Node string        `json:"node"`
	TS   int64         `json:"ts"`
	Data HeartbeatData `json:"data"`
}

type HeartbeatData struct {
	Priority int  `json:"priority"`
	Healthy  bool `json:"healthy"`
}

//
// ================================
// Prometheus Metrics
// ================================
//

type Metrics struct {
	BrokerHealthy prometheus.Gauge     // 1/0
	GroupNodes    *prometheus.GaugeVec // label: priority
	FencingActive prometheus.Gauge     // 1/0
}

func newMetrics() Metrics {
	return Metrics{
		BrokerHealthy: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "sentinel_broker_healthy",
			Help: "Health of local broker (1=ok,0=fail)",
		}),
		GroupNodes: promauto.NewGaugeVec(prometheus.GaugeOpts{
			Name: "sentinel_group_nodes",
			Help: "Healthy nodes per priority group",
		}, []string{"priority"}),
		FencingActive: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "sentinel_fencing_active",
			Help: "Whether this node is currently fenced (1/0)",
		}),
	}
}

//
// ================================
// Shared State
// ================================
//

type State struct {
	// peers: node -> (heartbeat, ts)
	peers map[string]struct {
		hb HeartbeatData
		ts int64
	}
	peersMu sync.Mutex

	priority        int
	quorumSize      int
	timeout         time.Duration
	gracePeriod     time.Duration
	fencingCooldown time.Duration

	lastFencing *time.Time
	lastError   *time.Time
	errorActive bool
	stateMu     sync.Mutex // protects lastFencing/lastError/errorActive

	healthURL string

	lastHealth bool // “gate”: whether node is allowed to be healthy by quorum decision
	isFenced   *bool

	metrics Metrics

	// Commands (match Rust env names)
	fenceCmd   string // FENCE_COMMAND
	defenceCmd string // DEFENCE_COMMAND
}

func newState(priority, quorumSize int, timeout, grace, cooldown time.Duration, healthURL string, metrics Metrics) *State {
	return &State{
		peers: make(map[string]struct {
			hb HeartbeatData
			ts int64
		}),
		priority:        priority,
		quorumSize:      quorumSize,
		timeout:         timeout,
		gracePeriod:     grace,
		fencingCooldown: cooldown,
		lastFencing:     nil,
		lastError:       nil,
		errorActive:     false,
		healthURL:       healthURL,
		lastHealth:      true, // initial: allowed healthy until quorum says otherwise
		isFenced:        nil,  // unknown at startup
		metrics:         metrics,
		fenceCmd:        getenvDefault("FENCE_COMMAND", "true"),
		defenceCmd:      getenvDefault("DEFENCE_COMMAND", "true"),
	}
}

func getenvDefault(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func (s *State) updatePeer(node string, data HeartbeatData, ts int64) {
	s.peersMu.Lock()
	s.peers[node] = struct {
		hb HeartbeatData
		ts int64
	}{hb: data, ts: ts}
	s.peersMu.Unlock()
}

func (s *State) countHealthy() map[int]int {
	now := time.Now().Unix()
	counts := make(map[int]int)
	s.peersMu.Lock()
	for _, v := range s.peers {
		if now-v.ts < int64(s.timeout.Seconds()) && v.hb.Healthy {
			counts[v.hb.Priority]++
		}
	}
	s.peersMu.Unlock()
	return counts
}

func (s *State) updateMetrics(counts map[int]int) {
	for prio, cnt := range counts {
		s.metrics.GroupNodes.WithLabelValues(fmt.Sprintf("%d", prio)).Set(float64(cnt))
	}
}

func (s *State) clearError() {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.errorActive {
		log.Info("Error condition cleared")
	}
	s.errorActive = false
	s.metrics.FencingActive.Set(0)
}

//
// ================================
/* System command helpers */
// ================================
//

func runCommand(cmd string) {
	// mimic Rust: split on whitespace; if empty use true; 30s max
	parts := strings.Fields(cmd)
	bin := "true"
	args := []string{}
	if len(parts) > 0 {
		bin = parts[0]
		args = parts[1:]
	}
	done := make(chan struct{})
	go func() {
		c := exec.Command(bin, args...)
		_ = c.Run()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		// timeout
	}
}

func (s *State) fenceNode(reason string) {
	shouldRun := false
	// set fence state
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.isFenced != nil && *s.isFenced {
		log.Debugf("Already fenced, skipping: %s", reason)
	} else {
		val := true
		s.isFenced = &val
		log.Errorf("Fencing node: %s", reason)
		s.metrics.FencingActive.Set(1)
		// immediately reflect as unhealthy in Prometheus
		s.metrics.BrokerHealthy.Set(0)
		shouldRun = true
	}
	if shouldRun {
		runCommand(s.fenceCmd)
	}
}

func (s *State) defenceNode(reason string) {
	shouldRun := false
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.isFenced != nil && !*s.isFenced {
		log.Debugf("Already de-fenced, skipping: %s", reason)
	} else {
		val := false
		s.isFenced = &val
		log.Infof("De-fencing node: %s", reason)
		s.metrics.FencingActive.Set(0)
		shouldRun = true
	}
	if shouldRun {
		runCommand(s.defenceCmd)
	}
}

//
// ================================
// Health Check (Broker)
// ================================
//

func (s *State) checkBrokerHealth() bool {
	// short-circuit: if fenced, always unhealthy
	s.stateMu.Lock()
	isFenced := (s.isFenced != nil && *s.isFenced)
	gateOpen := s.lastHealth
	s.stateMu.Unlock()

	if isFenced {
		log.Debug("Skipping broker check: node is fenced")
		return false
	}
	if !gateOpen {
		log.Debug("Skipping broker check: node marked unhealthy due to lost quorum")
		return false
	}

	req, _ := http.NewRequest("GET", s.healthURL, nil)
	if jwt := os.Getenv("JWT_TOKEN"); jwt != "" {
		req.Header.Set("Authorization", "Bearer "+jwt)
	}
	client := &http.Client{Timeout: 2 * time.Second}

	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	// Rust version: success if HTTP status is success; no body check.
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

//
// ================================
// Messaging (UDP)
// ================================
//

func sendMessage(conn *net.UDPConn, addr *net.UDPAddr, msg *Message) {
	data, _ := json.Marshal(msg)
	_, _ = conn.WriteToUDP(data, addr)
}

func listenHeartbeats(conn *net.UDPConn, st *State) {
	buf := make([]byte, 2048)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			// Typically blocks unless socket is closed.
			continue
		}
		var msg Message
		if err := json.Unmarshal(buf[:n], &msg); err != nil {
			continue
		}
		if msg.Type == "heartbeat" {
			st.updatePeer(msg.Node, msg.Data, msg.TS)
		}
	}
}

func sendHeartbeat(node string, conn *net.UDPConn, target *net.UDPAddr, st *State) {
	healthy := st.checkBrokerHealth()

	// Update gate and metric, like Rust does in heartbeat loop
	st.stateMu.Lock()
	st.lastHealth = healthy
	st.stateMu.Unlock()

	if healthy {
		st.metrics.BrokerHealthy.Set(1)
	} else {
		st.metrics.BrokerHealthy.Set(0)
	}

	hb := HeartbeatData{Priority: st.priority, Healthy: healthy}
	msg := Message{
		Type: "heartbeat",
		Node: node,
		TS:   time.Now().Unix(),
		Data: hb,
	}
	sendMessage(conn, target, &msg)
	st.updatePeer(node, hb, msg.TS)
}

//
// ================================
// Quorum Evaluation & Fencing
// ================================
//

func (s *State) checkAndFence(reason string) {
	now := time.Now()
	doFence := false

	s.stateMu.Lock()
	defer func() {
		s.stateMu.Unlock()
		if doFence {
			log.Errorf("Fencing triggered: %s", reason)
			s.fenceNode(reason)
		}
	}()

	// First time condition hit → start grace timer
	if !s.errorActive {
		s.errorActive = true
		s.lastError = &now
		log.Warnf("Condition detected: %s (starting grace timer)", reason)
		return
	}

	// Still within grace?
	if s.lastError != nil && now.Sub(*s.lastError) < s.gracePeriod {
		return
	}

	// Cooldown?
	if s.lastFencing != nil && now.Sub(*s.lastFencing) < s.fencingCooldown {
		return
	}

	// Trigger
	s.lastFencing = &now
	s.errorActive = false
	s.metrics.FencingActive.Set(1)
	doFence = true
}

func (s *State) quorumLoop() {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for range t.C {
		counts := s.countHealthy()
		s.updateMetrics(counts)

		// Determine active group (lowest priority number that meets quorum)
		var activeGroup *int
		for p := 1; p <= 10; p++ {
			if counts[p] >= s.quorumSize {
				pp := p
				activeGroup = &pp
				break
			}
		}

		myGroup := s.priority

		if activeGroup != nil {
			if myGroup == *activeGroup {
				// our group is active → allow health & de-fence
				s.defenceNode(fmt.Sprintf("Priority group %d is active", *activeGroup))
				s.stateMu.Lock()
				s.lastHealth = true
				s.stateMu.Unlock()
				s.metrics.BrokerHealthy.Set(1)
				s.clearError()
			} else {
				// higher-priority (or just other lower number) active → mark unhealthy + fence (with grace/cooldown)
				s.stateMu.Lock()
				s.lastHealth = false
				s.stateMu.Unlock()
				s.metrics.BrokerHealthy.Set(0)
				s.checkAndFence(fmt.Sprintf("Higher priority group %d is active", *activeGroup))
			}
		} else {
			// No group has quorum → mark unhealthy + fence
			log.Warnf("No priority group has quorum; marking group %d as unhealthy", myGroup)
			s.stateMu.Lock()
			s.lastHealth = false
			s.stateMu.Unlock()
			s.metrics.BrokerHealthy.Set(0)
			s.checkAndFence("No priority group has quorum")
		}
	}
}

//
// ================================
// HTTP Server
// ================================
//

func rootHandler(st *State) http.HandlerFunc {
	// Root returns 404 "unhealthy" if fenced or gate closed; else 200 "ok".
	return func(w http.ResponseWriter, r *http.Request) {
		st.stateMu.Lock()
		isFenced := (st.isFenced != nil && *st.isFenced)
		gateOpen := st.lastHealth
		st.stateMu.Unlock()

		if isFenced || !gateOpen {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "unhealthy\n")
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	}
}

func startHTTP(st *State, httpPort int) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/", rootHandler(st))
	addr := fmt.Sprintf(":%d", httpPort)
	go func() {
		log.Infof("HTTP server listening on %s", addr)
		if err := http.ListenAndServe(addr, mux); err != nil {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()
}

//
// ================================
// UDP Setup
// ================================
//

type udpEndpoints struct {
	readConn *net.UDPConn
	sendAddr *net.UDPAddr
}

func setupUDP(multicast string, port int) (*udpEndpoints, error) {
	if multicast != "" {
		// Multicast: join group for listening; also send to group addr.
		group, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", multicast, port))
		if err != nil {
			return nil, fmt.Errorf("resolve multicast: %w", err)
		}
		conn, err := net.ListenMulticastUDP("udp", nil, group)
		if err != nil {
			return nil, fmt.Errorf("listen multicast: %w", err)
		}
		_ = conn.SetReadBuffer(1 << 20)
		log.Infof("Joined multicast group %s:%d", multicast, port)
		return &udpEndpoints{readConn: conn, sendAddr: group}, nil
	}

	// Broadcast: bind 0.0.0.0:port and send to 255.255.255.255:port
	bind, err := net.ResolveUDPAddr("udp", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		return nil, fmt.Errorf("resolve bind: %w", err)
	}
	conn, err := net.ListenUDP("udp", bind)
	if err != nil {
		return nil, fmt.Errorf("listen udp: %w", err)
	}
	_ = conn.SetReadBuffer(1 << 20)
	sendAddr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("255.255.255.255:%d", port))
	if err != nil {
		return nil, fmt.Errorf("resolve broadcast: %w", err)
	}
	log.Infof("Listening for broadcast on 0.0.0.0:%d", port)
	return &udpEndpoints{readConn: conn, sendAddr: sendAddr}, nil
}

//
// ================================
// MAIN
// ================================
//

func main() {
	flag.Parse()

	// Validate
	if flagPriority < 1 {
		fmt.Fprintln(os.Stderr, "Error: --priority must be >= 1")
		flag.Usage()
		os.Exit(1)
	}

	// Logging
	if flagDebug {
		log.SetLevel(log.DebugLevel)
		log.Debug("Debug logging enabled")
	} else {
		log.SetLevel(log.InfoLevel)
	}
	log.SetFormatter(&log.TextFormatter{FullTimestamp: true})

	// Metrics + State
	metrics := newMetrics()
	state := newState(
		flagPriority,
		flagQuorumSize,
		flagTimeout,
		flagGracePeriod,
		flagFencingCooldown,
		flagHealthURL,
		metrics,
	)

	hostname, _ := os.Hostname()
	node := fmt.Sprintf("%s-prio%d", hostname, flagPriority)

	// UDP
	udpEP, err := setupUDP(flagMulticast, flagPort)
	if err != nil {
		log.Fatalf("UDP setup failed: %v", err)
	}
	defer udpEP.readConn.Close()

	// Start listener
	go listenHeartbeats(udpEP.readConn, state)

	// Heartbeat ticker
	go func() {
		t := time.NewTicker(flagHeartbeatInterval)
		defer t.Stop()
		for range t.C {
			sendHeartbeat(node, udpEP.readConn, udpEP.sendAddr, state)
		}
	}()

	// Quorum loop
	go state.quorumLoop()

	// HTTP server
	startHTTP(state, flagHTTPPort)

	// Keep alive forever
	select {}
}

// ================================
// (Optional) Tiny helper to read HTTP body if needed (unused)
// ================================
func readAll(r io.Reader) []byte {
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, r)
	return buf.Bytes()
}
