# Async Python P2P Distributed Chat Client

An asynchronous **peer-to-peer (P2P) chat client** built with **Python (`asyncio`)** for the *Computer Networks (CIC0124)* course at the **University of Brasília (UnB)**.

Each node operates simultaneously as client and server over direct persistent TCP connections, using a Rendezvous server for peer registration and periodic discovery.

---

## Key Features

- **Rendezvous Registration & Discovery:** Automatically registers on startup (`REGISTER`), periodically discovers active peers (`DISCOVER`), and cleanly unregisters on shutdown (`UNREGISTER`).
- **Direct Persistent TCP Mesh:** Manages inbound and outbound peer connections asynchronously with `asyncio` (no relay / single-hop direct messaging).
- **Custom Application Protocol:** Supports handshake (`HELLO` / `HELLO_OK`), keepalive heartbeat (`PING` / `PONG`), unicast messaging with acknowledgement (`SEND` / `ACK`), broadcast (`PUB`), and graceful teardown (`BYE` / `BYE_OK`).
- **Fault Tolerance & Auto-Reconnection:** Tracks peer state transitions and automatically retries disconnected peers via `reconnection_manager.py`.
- **Interactive CLI & Structured Logging:** Command-line chat interface (`cli.py`) paired with configurable observability/logging (`logging_config.py`).
- **Automated Test Suite:** 10 modular test files covering Rendezvous registration, handshakes, keepalive, unicast/broadcast messaging, reconnection, state transitions, CLI, and comprehensive end-to-end flows.

---

## Architecture & Modules

```text
.
├── main.py                    # Asyncio entry point, lifecycle & graceful shutdown
├── config.py / config.json    # Peer identity, namespace, ports & Rendezvous settings
├── rendezvous_connection.py   # REGISTER / DISCOVER / UNREGISTER client
├── peer_server.py             # TCP listener handling inbound peer sessions
├── peer_connection.py         # Persistent peer TCP session & protocol framing
├── peer_table.py              # Active peer registry & connection state machine
├── message_router.py          # Unicast (SEND/ACK) and broadcast (PUB) routing
├── reconnection_manager.py    # Background retry loop for dropped peers
├── cli.py                     # Interactive terminal user interface
├── logging_config.py          # Structured logging configuration
├── test/                      # 10 test suites + run_all_tests.py runner
└── latex_doc/                 # Technical report sources (LaTeX)
```

---

## Getting Started

### Prerequisites

- **Python 3.10+** (standard library `asyncio` — minimal/zero heavy external dependencies)

### Configuration

Edit `config.json` with your peer name, namespace, local listening port, and Rendezvous server host/port.

### Run the Client

```bash
git clone https://github.com/mariosantos-05/Redes_Computadores.git
cd Redes_Computadores
python3 main.py
```

### Run the Test Suite

```bash
python3 test/run_all_tests.py
```

---

## Team (UnB — CIC)

- **Mario Augusto Vieira dos Santos** ([@mariosantos-05](https://github.com/mariosantos-05))
- **Gabriel Gonçalves Caldo**
- **Daniel Rodrigues de Abreu**
