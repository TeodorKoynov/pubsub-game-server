# Peril

A multiplayer strategy game built with TypeScript and RabbitMQ, demonstrating pub/sub messaging patterns.

## Overview

Peril is a turn-based strategy game where players spawn units, move armies across locations, and engage in wars. The game uses RabbitMQ for real-time communication between the server and multiple clients through publish/subscribe messaging.

### Features

- **Pub/Sub Architecture**: Uses RabbitMQ with both direct and topic exchanges
- **Multiple Serialization Formats**: Supports JSON and MessagePack
- **Durable & Transient Queues**: Different queue types for different message priorities
- **Dead Letter Exchange**: Failed messages are routed to a DLX for debugging
- **Backpressure Handling**: Prefetch limits to control message flow
- **Multi-Server Support**: Run multiple server instances for horizontal scaling

## Prerequisites

- Node.js (v18+)
- Docker (for RabbitMQ)

## Installation

```bash
npm install
```

## Running RabbitMQ

Start the RabbitMQ container:

```bash
npm run rabbit:start
```

The RabbitMQ management UI will be available at http://localhost:15672 (guest/guest).

Other RabbitMQ commands:

```bash
npm run rabbit:stop   # Stop the container
npm run rabbit:logs   # View container logs
```

## Usage

### Start the Server

```bash
npm run server
```

Server commands:
- `pause` - Pause the game for all clients
- `resume` - Resume the game
- `quit` - Exit the server

### Start a Client

```bash
npm run client
```

Client commands:
- `spawn <unit_id> <location>` - Spawn a unit at a location
- `move <unit_id> <destination>` - Move a unit to a new location
- `status` - View your current game state
- `spam <count>` - Publish test log messages
- `help` - Show available commands
- `quit` - Exit the client

### Multi-Server Mode

Run multiple server instances for load balancing:

```bash
./src/scripts/multiserver.sh <number-of-instances>
```

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│   Client    │────▶│   RabbitMQ   │◀────│   Server    │
│  (Player)   │◀────│   Broker     │────▶│  (Game Log) │
└─────────────┘     └──────────────┘     └─────────────┘
```

### Exchanges

- `peril_direct` - Direct exchange for point-to-point messages (pause/resume)
- `peril_topic` - Topic exchange for pattern-matched routing (army moves, wars, logs)

### Message Types

| Message | Exchange | Routing Key | Format |
|---------|----------|-------------|--------|
| Pause/Resume | peril_direct | `pause` | JSON |
| Army Moves | peril_topic | `army_moves.*` | JSON |
| War Declarations | peril_topic | `war.*` | JSON |
| Game Logs | peril_topic | `game_logs.*` | MessagePack |

## Project Structure

```
src/
├── client/           # Game client
│   ├── index.ts      # Client entry point
│   └── handlers.ts   # Message handlers
├── server/           # Game server
│   └── index.ts      # Server entry point
├── internal/
│   ├── pubsub/       # RabbitMQ pub/sub utilities
│   │   ├── publish.ts
│   │   └── consume.ts
│   ├── routing/      # Exchange and routing key constants
│   │   └── routing.ts
│   └── gamelogic/    # Game mechanics
│       ├── gamestate.ts
│       ├── spawn.ts
│       ├── move.ts
│       ├── war.ts
│       └── ...
└── scripts/          # Utility scripts
    ├── rabbit.sh     # RabbitMQ Docker management
    └── multiserver.sh
```

## License

MIT