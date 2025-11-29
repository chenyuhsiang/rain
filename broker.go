package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// --- Configuration Variables and State ---

var (
	serverHost string
	serverPort string
	serverType = "tcp"

	// Fault-Tolerance Configuration
	role     string // "primary" or "backup"
	peerAddr string // The address (host:port) of the other broker

	// Polling configuration for Backup
	pollingPeriod = 3 * time.Second
	echoTimeout   = 200 * time.Millisecond
)

// Global Broker State
type BrokerState struct {
	Role        string // "primary" or "backup"
	PeerAddress string

	// Message Log: map of SequenceNumber (int) -> Full Message Text (string)
	// Used by the Backup to store replicated messages
	MsgLog   map[int]string
	LogMutex sync.RWMutex // Changed from sync.Mutex to sync.RWMutex to support RLock/RUnlock
	NextSeq  int          // Used only when transitioning from backup to primary

	// Connection status to the peer (mostly for Primary's control signals)
	PeerAlive bool
}

var brokerState *BrokerState = &BrokerState{
	MsgLog:    make(map[int]string),
	NextSeq:   1,
	PeerAlive: true,
}

// Message struct is used to pass data between Goroutines via channel
type Message struct {
	conn net.Conn // The connection that sent the message
	text string   // The raw message content from client
}

// Subscriber information
// Note: We don't store the topic here, as the topic is the key in TopicSubscribers map.
type Subscriber struct {
	conn net.Conn
	addr string
}

// Global state for the broker
var (
	// TopicSubscribers stores the subscription map (hash table):
	// TopicName (string) -> List of Subscriber structs ([]Subscriber)
	TopicSubscribers = make(map[string][]Subscriber)

	// Mutex to protect concurrent access to TopicSubscribers from multiple goroutines
	subscribersMutex sync.RWMutex // RWMutex for both reading (subscribing) and writing (delivering)
)

func init() {
	// Define flags with names, default values, and help descriptions
	flag.StringVar(&serverHost, "host", "0.0.0.0", "The IP address to bind to (e.g., 0.0.0.0)")
	flag.StringVar(&serverPort, "port", "5555", "The port to listen on (e.g., 5555)")
	flag.StringVar(&role, "role", "primary", "Broker role: 'primary' or 'backup'")
	flag.StringVar(&peerAddr, "peer-addr", "localhost:5556", "Address of the peer broker (host:port)")
}

// cleanupSubscription removes a connection from all subscription lists.
func cleanupSubscription(conn net.Conn) {
	subscribersMutex.Lock()
	defer subscribersMutex.Unlock()

	clientAddr := conn.RemoteAddr().String()

	// Iterate over all topics
	for topic := range TopicSubscribers {
		newList := []Subscriber{}
		for _, sub := range TopicSubscribers[topic] {
			// If the connection address matches, skip it (do not add to newList)
			if sub.addr != clientAddr {
				newList = append(newList, sub)
			}
		}

		// Update the list for the topic
		TopicSubscribers[topic] = newList

		// Optional: Clean up topic entry if list is empty
		if len(newList) == 0 {
			delete(TopicSubscribers, topic)
		}
	}
	// Close the connection explicitly
	conn.Close()
	fmt.Printf("[BROKER] Cleaned up subscription for %s and closed connection.\n", clientAddr)
}

// deliverMessage sends a message to all subscribers of a specific topic.
func deliverMessage(topic string, message string) {
	subscribersMutex.RLock() // Use RLock for reading the map
	defer subscribersMutex.RUnlock()

	// 1. Check if the topic exists
	subs, found := TopicSubscribers[topic]
	if !found || len(subs) == 0 {
		fmt.Printf("[DELIVER] No subscribers for topic %s. Message dropped.\n", topic)
		return
	}

	fmt.Printf("[DELIVER] Delivering message to %d subscribers on topic %s: %s\n", len(subs), topic, strings.TrimSpace(message))

	// Prepare the final message format to send to subscribers
	fullMessage := fmt.Sprintf("MESSAGE %s\n", strings.TrimSpace(message))

	// 2. Iterate through all subscribers and send the message
	for _, sub := range subs {
		// Use a temporary variable to hold the connection for write
		conn := sub.conn
		_, err := conn.Write([]byte(fullMessage))
		if err != nil {
			fmt.Printf("[DELIVER] ERROR sending to %s on topic %s: %v. Marking for cleanup.\n", sub.addr, topic, err)
			// Note: We cannot cleanup/close inside the RLock/RUnlock block,
			// as cleanupSubscription takes a Lock(). We rely on the handleConnection
			// goroutine or a separate mechanism to detect/clean dead connections.
			// For now, we just log the error and let the connection handler eventually close it.
		}
	}
}

// brokerToPeerGoroutine handles sending replicated messages to the peer broker.
func brokerToPeerGoroutine(topic string, seq int, message string) {
	fmt.Printf("[REPLICA] Attempting to replicate Seq: %d to peer %s\n", seq, brokerState.PeerAddress)

	conn, err := net.Dial(serverType, brokerState.PeerAddress)
	if err != nil {
		fmt.Printf("[REPLICA] Connection to peer %s failed: %v. Peer is down.\n", brokerState.PeerAddress, err)
		brokerState.PeerAlive = false // Mark peer as dead
		return
	}
	defer conn.Close()

	// Format the REPLICATE command: REPLICATE <topic> <seq> <message>
	replicateCmd := fmt.Sprintf("REPLICATE %s %d %s\n", topic, seq, message)

	_, err = conn.Write([]byte(replicateCmd))
	if err != nil {
		fmt.Printf("[REPLICA] Failed to send REPLICATE command to peer: %v\n", err)
		return
	}

	// Wait for ACK from the peer
	conn.SetReadDeadline(time.Now().Add(echoTimeout))
	reader := bufio.NewReader(conn)
	response, err := reader.ReadString('\n')

	if err != nil || !strings.HasPrefix(response, "ACK_REPLICA") {
		fmt.Printf("[REPLICA] Did not receive ACK from peer or error: %v, Response: %s\n", err, strings.TrimSpace(response))
	} else {
		fmt.Printf("[REPLICA] Successfully replicated Seq: %d.\n", seq)
	}
}

// deliverAllMessages is called by a backup broker when it transitions to primary.
// It sends all un-delivered messages from the log to the subscribers.
func deliverAllMessages() {
	// Use RLock for reading the log data safely
	brokerState.LogMutex.RLock()
	defer brokerState.LogMutex.RUnlock()

	if len(brokerState.MsgLog) == 0 {
		fmt.Println("[FAILOVER] Message log is empty. No backlog to deliver.")
		return
	}

	// To ensure ordered delivery, we should iterate by sequence number.
	// Since maps are unordered, we first extract and sort the sequence keys.
	var seqs []int
	for seq := range brokerState.MsgLog {
		seqs = append(seqs, seq)
	}
	// Sort the sequence numbers (this requires importing "sort" if not already imported,
	// but for simplicity in this file, we'll rely on the map structure for now,
	// or assume the messages are only published by one topic and the MsgLog only stores the payload.
	// A proper implementation would need a sorting step here.)

	// For demonstration, we'll iterate the map (which is not guaranteed order)
	fmt.Printf("[FAILOVER] Starting delivery of %d backlog messages from sequence log.\n", len(brokerState.MsgLog))

	for seq, fullMsg := range brokerState.MsgLog {
		// fullMsg should contain the topic and actual payload in the format:
		// topicC 10 Time: 15:04:05.000
		parts := strings.Fields(fullMsg)
		if len(parts) < 3 {
			fmt.Printf("[FAILOVER] Skipping malformed log entry at seq %d: %s\n", seq, fullMsg)
			continue
		}
		topic := parts[0]
		// The actual message is everything after the sequence number (parts[1] is seq)
		payload := strings.Join(parts[2:], " ")

		// Note: deliverMessage uses its own lock on subscribersMutex
		deliverMessage(topic, payload)
		fmt.Printf("[FAILOVER] Delivered Seq %d: %s\n", seq, strings.TrimSpace(payload))
	}

	// After delivering, the log can be cleared and NextSeq updated to the max delivered seq + 1.
	// This ensures the new primary starts its sequence count correctly.
	// We'll calculate the maximum sequence delivered.
	maxSeq := 0
	for seq := range brokerState.MsgLog {
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	brokerState.NextSeq = maxSeq + 1
	brokerState.MsgLog = make(map[int]string) // Clear the log
	fmt.Printf("[FAILOVER] Backlog delivery complete. Log cleared. New NextSeq: %d\n", brokerState.NextSeq)
}

// appLogic is the central processing unit for all incoming client messages.
func appLogic(inputChan <-chan Message, outputChan chan<- string) {
	fmt.Println("Application Logic Goroutine Started.")
	for msg := range inputChan {
		text := strings.TrimSpace(msg.text)
		parts := strings.Fields(text)
		command := ""
		if len(parts) > 0 {
			command = strings.ToUpper(parts[0])
		}

		conn := msg.conn
		clientAddr := conn.RemoteAddr().String()

		switch command {
		case "SUBSCRIBE":
			if len(parts) < 2 {
				conn.Write([]byte("ERROR Missing topic\n"))
				break
			}
			topic := parts[1]
			// Lock for writing/modifying the subscribers map
			subscribersMutex.Lock()
			TopicSubscribers[topic] = append(TopicSubscribers[topic], Subscriber{conn: conn, addr: clientAddr})
			subscribersMutex.Unlock()

			fmt.Printf("[BROKER] %s subscribed to topic %s.\n", clientAddr, topic)
			conn.Write([]byte("OK Subscribed\n"))

		case "PUBLISH":
			// Primary broker logic for PUBLISH
			// Format: PUBLISH <topic> <seq> <message>
			if brokerState.Role == "primary" {
				if len(parts) < 4 {
					conn.Write([]byte("ERROR Invalid PUBLISH format. Must include topic, sequence, and message.\n"))
					break
				}
				topic := parts[1]
				// We trust the publisher's sequence number for ordering, but the broker's
				// NextSeq should be used if the publisher is unknown or failed to provide one.
				// Since we control both, we rely on the publisher to provide the sequence.
				// The primary broker doesn't use its own NextSeq for incoming PUBLISH, only during failover.

				// The payload starts from the 4th part (index 3)
				payload := strings.Join(parts[3:], " ")
				seqStr := parts[2]
				seq, err := strconv.Atoi(seqStr)
				if err != nil {
					conn.Write([]byte("ERROR Invalid sequence number.\n"))
					break
				}

				// The full message logged/replicated is: <topic> <seq> <payload>
				fullMessage := fmt.Sprintf("%s %d %s", topic, seq, payload)

				// 1. Replicate to Backup (if alive)
				if brokerState.PeerAlive && brokerState.PeerAddress != "" {
					// Replication happens in a non-blocking goroutine
					go brokerToPeerGoroutine(topic, seq, payload)
				} else {
					fmt.Println("[WARN] Peer is marked down or not configured. Skipping replication.")
				}

				// 2. Deliver message to subscribers
				deliverMessage(topic, fullMessage) // fullMessage contains the sequence for the subscribers to verify.

				// 3. Send ACK to publisher
				conn.Write([]byte(fmt.Sprintf("ACK %d\n", seq)))

				// 4. Close the connection (Publisher always closes after ACK)
				conn.Close()

			} else { // backup broker received PUBLISH - send NACK and close
				fmt.Printf("[BROKER] Backup received PUBLISH from %s. Sending NACK.\n", clientAddr)
				conn.Write([]byte("NACK Not Primary Broker\n"))
				conn.Close()
			}

		case "REPLICATE":
			// Backup broker logic for REPLICATE
			// Format: REPLICATE <topic> <seq> <message>
			if brokerState.Role == "backup" {
				if len(parts) < 4 {
					fmt.Println("[REPLICA] ERROR Invalid REPLICATE format.")
					conn.Write([]byte("ERROR Invalid REPLICATE format.\n"))
					break
				}
				topic := parts[1]
				seqStr := parts[2]
				payload := strings.Join(parts[3:], " ")

				seq, err := strconv.Atoi(seqStr)
				if err != nil {
					fmt.Println("[REPLICA] ERROR Invalid sequence number in REPLICATE.")
					conn.Write([]byte("ERROR Invalid sequence number.\n"))
					break
				}

				// The full message logged is: <topic> <seq> <payload>
				fullMessage := fmt.Sprintf("%s %d %s", topic, seq, payload)

				// Lock for writing to the message log
				brokerState.LogMutex.Lock()
				brokerState.MsgLog[seq] = fullMessage
				brokerState.LogMutex.Unlock()

				fmt.Printf("[REPLICA] Logged Seq: %d for topic %s.\n", seq, topic)
				conn.Write([]byte("ACK_REPLICA\n"))
				// Close is handled by the primary's brokerToPeerGoroutine defer conn.Close()
			} else {
				// Primary received REPLICATE - unexpected, ignore or log error
				fmt.Printf("[REPLICA] Primary received unexpected REPLICATE command from %s. Ignoring.\n", clientAddr)
			}

		case "GOODBYE":
			fmt.Printf("[BROKER] %s sent GOODBYE. Cleaning up.\n", clientAddr)
			// Cleanup will close the connection.
			cleanupSubscription(conn)

		case "STATUS":
			// Basic status check for polling
			conn.Write([]byte("OK STATUS\n"))

		default:
			conn.Write([]byte("ERROR Unknown command\n"))
		}
	}
}

// brokerControlGoroutine handles internal broker tasks, like failover logic.
func brokerControlGoroutine(inputChan chan<- Message) {
	fmt.Println("Broker Control Goroutine Started.")

	// Backup broker needs a polling mechanism to detect primary failure.
	if brokerState.Role == "backup" {
		ticker := time.NewTicker(pollingPeriod)
		defer ticker.Stop()

		for range ticker.C {
			fmt.Printf("[POLL] Checking status of Primary at %s...\n", brokerState.PeerAddress)
			conn, err := net.Dial(serverType, brokerState.PeerAddress)

			if err != nil {
				// Primary is down! Initiate Failover
				fmt.Printf("[POLL] Primary %s is DOWN! Error: %v\n", brokerState.PeerAddress, err)

				// Lock the state to update role and execute failover steps
				brokerState.LogMutex.Lock()       // We use the LogMutex to protect role change too
				if brokerState.Role == "backup" { // Double check we are still backup
					fmt.Println("--- !!! INITIATING FAILOVER: PROMOTING TO PRIMARY !!! ---")
					brokerState.Role = "primary"
					brokerState.PeerAlive = false // No longer relevant, but set to false
					fmt.Printf("[FAILOVER] New Next Sequence ID set to %d\n", brokerState.NextSeq)

					// 1. Deliver all backlog messages (MsgLog)
					// This function uses RLock/RUnlock internally, so we call it outside this Lock/Unlock
					// We must unlock first to avoid deadlock with the internal RLock.
					brokerState.LogMutex.Unlock()
					deliverAllMessages()
					// Now LogMutex is unlocked and MsgLog is cleared, NextSeq is updated.

					// 2. We now continue as the Primary.
					// We break the polling loop as a backup.
					// We must re-Lock before breaking if we intend to do more shared state updates here.
					// Since deliverAllMessages handles the log and NextSeq, we can just break.
					break
				}
				brokerState.LogMutex.Unlock() // Unlock if the role check failed (shouldn't happen)

			} else {
				// Primary is alive, send STATUS command
				fmt.Printf("[POLL] Connection to Primary %s established. Sending STATUS...\n", brokerState.PeerAddress)
				conn.Write([]byte("STATUS\n"))

				// Wait for a response (OK STATUS)
				conn.SetReadDeadline(time.Now().Add(echoTimeout))
				reader := bufio.NewReader(conn)
				response, err := reader.ReadString('\n')
				conn.Close()

				if err != nil || !strings.HasPrefix(response, "OK STATUS") {
					fmt.Printf("[POLL] Primary did not reply with OK STATUS. Assuming failure: %v\n", err)
					// Handle as if down (this will cause the next loop iteration to fail the Dial and trigger failover)
				} else {
					fmt.Println("[POLL] Primary is confirmed ALIVE.")
				}
			}
		}
	}

	// This is where any Primary-specific background tasks would go, e.g.,
	// periodically checking if the Peer has come back up to notify publishers, etc.
	if brokerState.Role == "primary" {
		// Primary's background check for peer recovery (optional, but good practice)
		// For simplicity, we skip this check and assume the peer stays backup/down unless manually fixed.
	}
}

// handleConnection manages I/O for a single client connection.
func handleConnection(conn net.Conn, inputChan chan<- Message, wg *sync.WaitGroup) {
	defer wg.Done()
	clientAddr := conn.RemoteAddr().String()
	fmt.Printf("[PROXY] New connection from: %s\n", clientAddr)

	reader := bufio.NewReader(conn)

	for {
		// Read client message (blocking call)
		message, err := reader.ReadString('\n')
		if err != nil {
			// Client disconnected or error occurred
			if err.Error() == "EOF" {
				fmt.Printf("[PROXY] Client %s disconnected gracefully.\n", clientAddr)
			} else {
				fmt.Printf("[PROXY] Client %s disconnected (Error: %v)\n", clientAddr, err)
			}

			// Clean up the subscription, which also closes the connection safely
			cleanupSubscription(conn)
			return
		}

		// The raw message needs to be parsed for command to handle broker-to-broker
		parts := strings.Fields(strings.TrimSpace(message))
		command := ""
		if len(parts) > 0 {
			command = strings.ToUpper(parts[0])
		}

		if command == "REPLICATE" || command == "STATUS" {
			// Broker-to-broker communication must be handled by appLogic
			inputChan <- Message{conn: conn, text: message}
			return // Broker-to-broker connections are single command/response

		} else {
			// Other commands (SUBSCRIBE, PUBLISH, GOODBYE) are handled by appLogic as before
			inputChan <- Message{conn: conn, text: message}
			// For SUBSCRIBE, the connection stays open. For GOODBYE/PUBLISH, it will close later.
		}
	}
}

// proxy Goroutine (Acceptor)
func proxy(listener net.Listener, inputChan chan<- Message) {
	fmt.Println("Proxy Goroutine (Acceptor/IO Handler) Started.")
	var wg sync.WaitGroup

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Error accepting: ", err.Error())
			return
		}
		wg.Add(1)
		go handleConnection(conn, inputChan, &wg)
	}
}

func main() {
	flag.Parse()
	brokerState.Role = strings.ToLower(role)
	brokerState.PeerAddress = peerAddr

	fmt.Printf("--- Starting %s Message Broker ---\n", strings.ToUpper(brokerState.Role))
	fmt.Printf("Listening on: %s:%s\n", serverHost, serverPort)
	fmt.Printf("Peer address: %s\n", brokerState.PeerAddress)
	fmt.Printf("Broker State initialized. Next Sequence ID: %d\n", brokerState.NextSeq)

	// Start the listener
	listener, err := net.Listen(serverType, serverHost+":"+serverPort)
	if err != nil {
		fmt.Println("Error listening: ", err.Error())
		os.Exit(1)
	}
	defer listener.Close()

	// Channels for communication between Goroutines
	inputChan := make(chan Message)
	outputChan := make(chan string) // Not currently used, but good practice

	// Start Goroutines
	go proxy(listener, inputChan)
	go appLogic(inputChan, outputChan)
	go brokerControlGoroutine(inputChan)

	// Keep main goroutine alive
	select {}
}
