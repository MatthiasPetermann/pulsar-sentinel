package main

import (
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
)

//
// -------------------------
// Cluster Message Format
// -------------------------

// Message defines the generic wrapper for cluster UDP packets.
// Currently only "heartbeat" messages are supported.
type Message struct {
	Type string          `json:"type"`
	Node string          `json:"node"`
	TS   int64           `json:"ts"`
	Data json.RawMessage `json:"data"`
}

// HeartbeatData defines the payload of a heartbeat message.
type HeartbeatData struct {
	Priority int  `json:"priority"` // group priority (1 = highest)
	Healthy  bool `json:"healthy"`  // true if the broker is healthy
}

//
// -------------------------
// Global State
// -------------------------

var (
	Version string

	// Heartbeats from all known peers
	peers     = make(map[string]HeartbeatData)
	peersTS   = make(map[string]int64)
	peersLock sync.Mutex

	// Fencing state
	lastFencing time.Time
	lastError   time.Time
	errorActive bool

	// CLI flags
	priority               int
	port                   int
	httpPort               int
	heartbeatIntvl         time.Duration
	brokerHealthCheckIntvl time.Duration
	timeout                time.Duration
	gracePeriod            time.Duration
	fencingCooldown        time.Duration
	quorumSize             int
	debug                  bool
	multicastGroup         string
	healthcheckURL         string

	brokerHealthy     bool
	brokerHealthyLock sync.RWMutex
)

//
// -------------------------
// CLI Flags
// -------------------------

func parseFlags() {
	flag.IntVar(&priority, "priority", -1, "Node priority (1 = highest) [REQUIRED]")
	flag.IntVar(&port, "port", 3001, "UDP port for heartbeats")
	flag.IntVar(&httpPort, "http-port", 3000, "HTTP port for health endpoint")
	flag.DurationVar(&heartbeatIntvl, "heartbeat-interval", 5*time.Second, "Interval between heartbeats")
	flag.DurationVar(&brokerHealthCheckIntvl, "broker-healthcheck-interval", 15*time.Second, "Interval for asynchronous broker health check")
	flag.DurationVar(&timeout, "timeout", 15*time.Second, "Max age of a heartbeat before node considered dead")
	flag.DurationVar(&gracePeriod, "grace-period", 20*time.Second, "How long a failure must persist before fencing")
	flag.DurationVar(&fencingCooldown, "fencing-cooldown", 60*time.Second, "Cooldown between fencing actions")
	flag.IntVar(&quorumSize, "quorum-size", 2, "Minimum healthy nodes required per group")
	flag.BoolVar(&debug, "debug", false, "Enable debug logging")
	flag.StringVar(&multicastGroup, "multicast", "", "Multicast group (e.g. 239.0.0.1). If empty, broadcast is used")
	flag.StringVar(&healthcheckURL, "healthcheck", "http://localhost:8080/admin/v2/brokers/health", "Healthcheck URL for the local broker")

	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(),
			"Pulsar Sentinel %s\nUsage: %s --priority <1..N> [options]\n\nOptions:\n",
			Version, os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()

	// Allow environment variable override
	if envURL := os.Getenv("HEALTHCHECK_URL"); envURL != "" {
		healthcheckURL = envURL
	}

	if priority < 1 {
		log.Error("Error: --priority must be >= 1")
		flag.Usage()
		os.Exit(1)
	}

	if debug {
		log.SetLevel(log.DebugLevel)
		log.Debug("Debug logging enabled")
	} else {
		log.SetLevel(log.InfoLevel)
	}
	log.SetFormatter(&log.TextFormatter{FullTimestamp: true})

	log.Infof("Using broker healthcheck URL: %s", healthcheckURL)
	log.Infof("Asynchronous broker healthcheck interval: %s", brokerHealthCheckIntvl)
}

//
// -------------------------
// Broker Health
// -------------------------

// performBrokerHealthCheck queries the configured broker’s health endpoint.
// Returns true if HTTP 200 and body "ok" are received.
func performBrokerHealthCheck() bool {
	jwt := os.Getenv("JWT_TOKEN")
	client := &http.Client{Timeout: 2 * time.Second}

	req, _ := http.NewRequest("GET", healthcheckURL, nil)
	if jwt != "" {
		req.Header.Set("Authorization", "Bearer "+jwt)
	}
	resp, err := client.Do(req)
	if err != nil {
		log.Debugf("Broker healthcheck failed: %v", err)
		return false
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		log.Debugf("Broker healthcheck returned %d", resp.StatusCode)
		return false
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Debugf("Error reading healthcheck body: %v", err)
		return false
	}

	if string(body) != "ok" {
		log.Debugf("Broker healthcheck body unexpected: %q", string(body))
		return false
	}

	log.Debug("Broker healthcheck successful")
	return true
}

// getBrokerHealth is the thread-safe way to get the current broker health status.
func getBrokerHealth() bool {
	brokerHealthyLock.RLock() // Read-Lock
	defer brokerHealthyLock.RUnlock()
	return brokerHealthy
}

// setBrokerHealth is the thread-safe way to set the broker health status.
func setBrokerHealth(status bool) {
	brokerHealthyLock.Lock() // Write-Lock
	defer brokerHealthyLock.Unlock()
	brokerHealthy = status
}

// startBrokerHealthChecker starts a goroutine that periodically checks the broker's health.
func startBrokerHealthChecker() {
	// Initialer Check, um den Status sofort zu setzen
	setBrokerHealth(performBrokerHealthCheck())
	log.Infof("Initial broker health status: %t", getBrokerHealth())

	ticker := time.NewTicker(brokerHealthCheckIntvl)
	go func() {
		for range ticker.C {
			newStatus := performBrokerHealthCheck()
			if newStatus != getBrokerHealth() {
				log.Infof("Broker health status changed from %t to %t", getBrokerHealth(), newStatus)
			}
			setBrokerHealth(newStatus)
		}
	}()
}

//
// -------------------------
// HTTP Health Endpoint
// -------------------------

// evaluateClusterHealth determines whether this node should be considered "active"
// from a cluster perspective. It returns true if:
//   - the local priority group maintains quorum, AND
//   - no higher-priority group currently has quorum.
func evaluateClusterHealth() bool {
	now := time.Now().Unix()
	groupCounts := make(map[int]int)

	// Count healthy peers per priority level
	peersLock.Lock()
	for node, hb := range peers {
		age := now - peersTS[node]
		if age < int64(timeout.Seconds()) && hb.Healthy {
			groupCounts[hb.Priority]++
		}
	}
	peersLock.Unlock()

	myCount := groupCounts[priority]
	if myCount < quorumSize {
		log.Debugf("Cluster health: group %d lost quorum (%d/%d)", priority, myCount, quorumSize)
		return false
	}

	for p := 1; p < priority; p++ {
		if groupCounts[p] >= quorumSize {
			log.Debugf("Cluster health: higher priority group %d has quorum (%d/%d)", p, groupCounts[p], quorumSize)
			return false
		}
	}

	return true
}

// httpStatusHandler exposes the combined health of this node:
// local broker health + cluster quorum/priority logic.
func httpStatusHandler(w http.ResponseWriter, r *http.Request) {
	localHealthy := getBrokerHealth() // <-- Verwendet die asynchrone Variable
	clusterHealthy := evaluateClusterHealth()

	if localHealthy && clusterHealthy {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintln(w, "fail")

		if !localHealthy {
			log.Warn("HTTP health: local broker unhealthy")
		}
		if !clusterHealthy {
			log.Warn("HTTP health: cluster quorum or priority violation")
		}
	}
}

//
// -------------------------
// Messaging
// -------------------------

// sendMessage sends a UDP packet (either multicast or broadcast).
func sendMessage(msg Message, conn *net.UDPConn) {
	data, _ := json.Marshal(msg)
	var addr *net.UDPAddr
	var err error

	if multicastGroup != "" {
		addr, err = net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", multicastGroup, port))
	} else {
		addr, err = net.ResolveUDPAddr("udp", fmt.Sprintf("255.255.255.255:%d", port))
	}

	if err != nil {
		log.Warnf("Failed to resolve target address: %v", err)
		return
	}

	_, err = conn.WriteToUDP(data, addr)
	if err != nil {
		log.Warnf("Failed to send %s: %v", msg.Type, err)
	} else {
		log.Debugf("Sent %s: %+v", msg.Type, msg)
	}
}

// sendHeartbeat builds and sends this node’s heartbeat to the cluster.
func sendHeartbeat(node string, conn *net.UDPConn) {
	hb := HeartbeatData{
		Priority: priority,
		Healthy:  getBrokerHealth(),
	}
	msg := Message{
		Type: "heartbeat",
		Node: node,
		TS:   time.Now().Unix(),
	}
	data, _ := json.Marshal(hb)
	msg.Data = data
	sendMessage(msg, conn)

	// Update local state
	peersLock.Lock()
	peers[node] = hb
	peersTS[node] = msg.TS
	peersLock.Unlock()
}

// listenHeartbeats listens for incoming UDP packets and updates peer state.
func listenHeartbeats(conn *net.UDPConn) {
	buf := make([]byte, 2048)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err == nil {
			var msg Message
			if err := json.Unmarshal(buf[:n], &msg); err != nil {
				log.Warnf("Invalid message: %v", err)
				continue
			}
			if msg.Type == "heartbeat" {
				var hb HeartbeatData
				if err := json.Unmarshal(msg.Data, &hb); err == nil {
					peersLock.Lock()
					peers[msg.Node] = hb
					peersTS[msg.Node] = msg.TS
					peersLock.Unlock()
					log.Debugf("Received heartbeat from %s: %+v", msg.Node, hb)
				}
			}
		}
	}
}

//
// -------------------------
// Quorum Logic
// -------------------------

// checkQuorum evaluates cluster state and enforces fencing rules:
//  1. My group must maintain quorum, otherwise fence.
//  2. If a higher-priority group has quorum, fence.
//  3. Otherwise, remain active.
func checkQuorum() {
	now := time.Now().Unix()
	groupCounts := make(map[int]int)

	// Count healthy nodes per group
	peersLock.Lock()
	for node, hb := range peers {
		age := now - peersTS[node]
		if age < int64(timeout.Seconds()) && hb.Healthy {
			groupCounts[hb.Priority]++
		}
	}
	peersLock.Unlock()

	log.Infof("Current group counts: %+v", groupCounts)

	myCount := groupCounts[priority]
	if myCount < quorumSize {
		triggerFence(fmt.Sprintf("Group %d lost quorum (%d/%d)", priority, myCount, quorumSize))
		return
	}

	for p := 1; p < priority; p++ {
		if groupCounts[p] >= quorumSize {
			triggerFence(fmt.Sprintf("Higher priority group %d restored quorum (%d/%d)", p, groupCounts[p], quorumSize))
			return
		}
	}

	resetError()
}

//
// -----------------
// Fencing Logic
// -----------------

// triggerFence applies grace period and cooldown before executing fencing.
func triggerFence(reason string) {
	now := time.Now()

	if !errorActive {
		errorActive = true
		lastError = now
		log.Warnf("Condition detected: %s (starting grace timer)", reason)
		return
	}

	if now.Sub(lastError) < gracePeriod {
		remaining := int((gracePeriod - now.Sub(lastError)).Seconds())
		log.Warnf("Condition persists: waiting grace period (%ds left)", remaining)
		return
	}

	if now.Sub(lastFencing) < fencingCooldown {
		remaining := int((fencingCooldown - now.Sub(lastFencing)).Seconds())
		log.Warnf("Fencing skipped (cooldown active, %ds left)", remaining)
		return
	}

	log.Errorf("Fencing triggered: %s", reason)
	fenceNode()
	lastFencing = now
	errorActive = false
}

// resetError clears the error state when conditions return to normal.
func resetError() {
	if errorActive {
		log.Info("Error condition cleared, node remains active")
	}
	errorActive = false
}

// fenceNode executes the fencing command.
// Default: "true"
// Override via environment variable: FENCING_COMMAND
func fenceNode() {
	fencingCmd := os.Getenv("FENCING_COMMAND")
	if fencingCmd == "" {
		fencingCmd = "true"
	}

	parts := strings.Fields(fencingCmd)
	if len(parts) == 0 {
		log.Errorf("Invalid FENCING_COMMAND (empty)")
		return
	}

	log.Infof("Executing fencing command: %q", fencingCmd)
	cmd := exec.Command(parts[0], parts[1:]...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		log.Errorf("Error executing fencing command: %v", err)
	}
	log.Infof("Fencing command output: %s", string(out))
}

//
// -------------------------
// Main
// -------------------------

func main() {
	parseFlags()
	hostname, _ := os.Hostname()
	node := fmt.Sprintf("%s-prio%d", hostname, priority)

	// Initialize UDP socket (multicast or broadcast)
	var conn *net.UDPConn
	var err error

	if multicastGroup != "" {
		addr, _ := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", multicastGroup, port))
		conn, err = net.ListenMulticastUDP("udp", nil, addr)
		if err != nil {
			log.Fatalf("Failed to join multicast group: %v", err)
		}
		log.Infof("Joined multicast group %s:%d", multicastGroup, port)
	} else {
		addr, _ := net.ResolveUDPAddr("udp", fmt.Sprintf("0.0.0.0:%d", port))
		conn, err = net.ListenUDP("udp", addr)
		if err != nil {
			log.Fatalf("Failed to bind UDP port %d: %v", port, err)
		}
		log.Infof("Listening for broadcast on 0.0.0.0:%d", port)
	}
	defer conn.Close()

	// Start background health checker
	startBrokerHealthChecker()

	// Start receiving heartbeats
	go listenHeartbeats(conn)

	// Start sending heartbeats
	hbTicker := time.NewTicker(heartbeatIntvl)
	go func() {
		for range hbTicker.C {
			sendHeartbeat(node, conn)
		}
	}()

	// Start HTTP health endpoint
	go func() {
		http.HandleFunc("/", httpStatusHandler)
		addr := fmt.Sprintf(":%d", httpPort)
		log.Infof("Starting HTTP health server on %s", addr)
		if err := http.ListenAndServe(addr, nil); err != nil {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	// Periodic quorum evaluation
	for {
		time.Sleep(10 * time.Second)
		checkQuorum()
	}
}
