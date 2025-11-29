package main

import (
	"bufio"
	"container/list"
	"flag"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// --- Configuration Variables ---
var (
	primaryAddr string = "localhost:5555"
	backupAddr  string = "localhost:5556"
	serverType         = "tcp"
	topic              = "topicC" // Required by assignment, but can be overridden by flag
)

// Active state for publisher
var (
	currentAddr string
	retryDelay      = 3 * time.Second
	maxRetries      = 3
	seq         int = 0 // Sequence number, starts at 0, incremented before sending (starting at 1)

	// Message Log: Stores the last 5 sent messages (Sequence Number -> Payload)
	recentMessages    *list.List = list.New()
	maxRecentMessages            = 5
	logMutex          sync.Mutex
)

func init() {
	// *** The -topic flag is defined here ***
	flag.StringVar(&primaryAddr, "primary-addr", primaryAddr, "Primary Broker Address (host:port)")
	flag.StringVar(&backupAddr, "backup-addr", backupAddr, "Backup Broker Address (host:port)")
	flag.StringVar(&topic, "topic", topic, "Topic name for publishing messages (Assignment Requirement: topicC)")
}

// storeMessage logs the message and maintains the maxRecentMessages limit.
func storeMessage(seq int, payload string) {
	logMutex.Lock()
	defer logMutex.Unlock()

	// Add new message to the front
	recentMessages.PushFront(fmt.Sprintf("Seq: %d, Payload: %s", seq, payload))

	// Remove oldest message if the list exceeds the limit
	if recentMessages.Len() > maxRecentMessages {
		recentMessages.Remove(recentMessages.Back())
	}
}

// connectWithRetry attempts to establish a connection to a broker, trying both primary and backup.
func connectWithRetry() (net.Conn, string, error) {
	addresses := []string{primaryAddr, backupAddr}

	if currentAddr == "" {
		currentAddr = primaryAddr
	}

	for attempt := 0; attempt < maxRetries*2; attempt++ {
		addrToTry := addresses[attempt%len(addresses)]

		if currentAddr != addrToTry && attempt > 0 {
			// Switch to the other broker after the first failed attempt
			currentAddr = addrToTry
			fmt.Printf("[PUB] Attempting to switch connection to standby Broker: %s\n", currentAddr)
		} else if attempt > 0 {
			fmt.Printf("[PUB] Connection failed, retrying connection to %s in %v...\n", currentAddr, retryDelay)
			time.Sleep(retryDelay)
		}

		conn, err := net.DialTimeout(serverType, currentAddr, 1*time.Second)
		if err == nil {
			return conn, currentAddr, nil
		}

		fmt.Printf("[PUB] Connection to %s failed: %v\n", currentAddr, err)
	}

	return nil, "", fmt.Errorf("Maximum retry attempts reached, unable to connect to any Broker")
}

func main() {
	flag.Parse()

	fmt.Println("--- Publisher Started ---")
	fmt.Printf("Topic: %s | Rate: 10 Hz | Log Size: %d\n", topic, 10, maxRecentMessages)

	// Set up the ticker for 10 Hz (every 100 milliseconds)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	// Wait for the experiment to run for 30 seconds
	endTimer := time.After(30 * time.Second)

	for {
		select {
		case <-endTimer:
			fmt.Println("\n--- 30 Second test finished. Publisher exiting sending loop. ---")

			// Print the last 5 messages sent
			logMutex.Lock()
			fmt.Println("\n--- Last 5 Sent Messages (for verification) ---")
			for e := recentMessages.Front(); e != nil; e = e.Next() {
				fmt.Println("  ", e.Value)
			}
			logMutex.Unlock()
			return

		case <-ticker.C:
			// 1. Establish connection (with retry and failover logic)
			conn, connectedAddr, err := connectWithRetry()
			if err != nil {
				// If we can't connect, skip this tick and wait for the next retry attempt
				fmt.Println("[WARN] Unable to connect to any Broker, skipping this send attempt.")
				continue
			}

			// Increment sequence number *before* sending
			seq++
			messagePayload := fmt.Sprintf("Time: %s", time.Now().Format("15:04:05.000"))

			// Format the PUBLISH command: PUBLISH <topic> <seq> <message>
			publishCmd := fmt.Sprintf("PUBLISH %s %d %s\n", topic, seq, messagePayload)

			// 2. Send PUBLISH request
			_, err = conn.Write([]byte(publishCmd))
			if err != nil {
				fmt.Printf("[PUB] Failed to send Seq: %d to %s: %v\n", seq, connectedAddr, err.Error())
				conn.Close()
				// Decrement seq because the send failed; we need to retry this sequence number
				seq--
				time.Sleep(retryDelay)
				continue
			}

			// 3. Wait for ACK
			conn.SetReadDeadline(time.Now().Add(1 * time.Second))
			reader := bufio.NewReader(conn)

			response, err := reader.ReadString('\n')
			conn.Close()

			if err != nil || !strings.HasPrefix(response, "ACK") {
				fmt.Printf("[PUB] Failed to receive ACK for Seq: %d (Possible crash/unstable network): %v. Will retry sending this Seq next time.\n", seq, err)
				// Decrement seq because processing failed (ACK not received); need to retry
				seq--
				continue
			} else {
				// 4. Success: Store message in log and print
				storeMessage(seq, messagePayload)
				fmt.Printf("[PUB] Successfully sent Seq: %d, Broker: %s, Response: %s", seq, connectedAddr, strings.TrimSpace(response))
			}
		}
	}
}
