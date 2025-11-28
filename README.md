# P2P Gossip & Liveness Check System

This project implements a peer-to-peer (P2P) network using Python's `asyncio`. The system comprises three main components:

- **node.py**  
- **Seed.py**  
- **Peer.py**


## Components Overview

### 1. node.py

This module provides the foundational classes used by both peers and seeds to manage connections and messages.

- **Node**  
  The base class that represents a network entity (peer or seed). It includes methods for:
  - **Encoding/Decoding Messages:** Uses JSON to encode messages, appending a null terminator (`\0`) to separate messages.
  - **Sending/Receiving Data:** Methods to write messages to and read messages from the network.
  
- **PeerNode (subclass of Node)**  
  Represents a neighboring peer node. It supports:
  - Establishing peer-to-peer connections.
  - Sending specific messages like gossip messages, liveness requests, and liveness replies.
  
- **SeedNode (subclass of Node)**  
  Represents a neighboring seed node. It handles:
  - Connecting to a seed.
  - Sending registration requests.
  - Notifying the seed about dead peers.
  - Requesting a list of active peers.
  
- **NodeList & Its Derivatives**  
  - **NodeList:** A basic list to maintain node objects.
  - **PeerNodeList:** Manages a list of `PeerNode` objects with helper methods for broadcasting gossip and liveness messages.
  - **SeedNodeList:** Manages a list of `SeedNode` objects and helps broadcast notifications about dead peers.

---

### 2. Seed.py

The seed server acts as a centralized registration and discovery point.

- **Key Responsibilities:**
  - **Registration:** Accepts registration requests from peers and stores their addresses.
  - **Peer List Requests:** Responds with the list of active peers when requested.
  - **Dead Peer Notifications:** Updates its list when a peer is reported as dead.
  
- **Usage Example:**
  ```bash
  python3 Seed.py -ip localhost -port 44163 -out output_seed.txt
  ```
  - **-ip:** The IP address on which the seed server binds.
  - **-port:** The port number for the seed server.

---

### 3. Peer.py

Each peer node creates its own server to accept incoming connections from other peers and interacts with seeds to discover additional peers.

- **Key Responsibilities:**
  - **Starting a Peer Server:** Listens for connections from other peers.
  - **Seed Query:** Reads seed addresses from a configuration file (`config.txt`), connects to them, and retrieves a list of active peers.
  - **Peer Connections:** Establishes direct connections with some of the discovered peers.
  - **Gossip Messages:** Periodically broadcasts gossip messages (e.g., "Message-0", "Message-1", …) to all connected peers. Each message is logged with a timestamp, IP, and port.
  - **Liveness Checks:** Sends periodic liveness requests to verify that connected peers are still active. If a peer fails to respond after several attempts, it is marked as dead, and the seed is notified.
  - **Message Dispatching:** Uses an internal message queue to manage outgoing messages.
  
- **Usage Example:**
  ```bash
  python3 Peer.py -ip localhost -port 8921 -in config.txt -out output_peer:localhost:8921.txt
  ```
  - **-ip:** The IP address for the peer.
  - **-port:** The port number for the peer.
  - **-in:** The configuration file containing seed addresses.

  You can run multiple peers (each on a different port) in separate terminals. For example:
  ```bash
  python3 Peer.py -ip localhost -port 8922 -in config.txt
  ```

---

## config.txt

The configuration file (e.g., `config.txt`) should contain the addresses of seed nodes. Each line must list an IP and port separated by a comma. For example:

```
localhost,44163
```

---

## Running the Complete System

1. **Start the Seed Server:**

   Open a terminal and run:
   ```bash
   python3 Seed.py -ip localhost -port 44163 -out output_seed.txt
   ```
   The seed server will bind to the specified IP and port and log its output to `output_seed.txt` (or the default file if **-out** is not provided).

2. **Start Peer Nodes:**

   Open separate terminals for each peer. For example:
   ```bash
   python3 Peer.py -ip localhost -port 8921 -in config.txt -out output_peer_8921.txt
   python3 Peer.py -ip localhost -port 8922 -in config.txt -out output_peer_8922.txt
   python3 Peer.py -ip localhost -port 8923 -in config.txt -out output_peer_8923.txt
   ```

3. **Monitor the Logs:**

   - **Seed Server:** Output will appear in the file specified (e.g., `output_seed.txt`).
   - **Peer Nodes:** Each peer logs its events in its own output file (e.g., `output_peer_8921.txt`, etc.).

