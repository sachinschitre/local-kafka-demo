# Local Kafka Demo

A beginner-friendly Kafka demo system that simulates a real-world CoffeeShop orders workflow using event-driven architecture.

## 🏗️ Project Structure

```
local-kafka-demo/
├── apps/
│   ├── orders-api/          # CoffeeShop orders API (Kafka producer)
│   └── orders-worker/       # Orders processing worker (Kafka consumer)
├── tools/
│   ├── make/               # Makefile with common tasks
│   └── scripts/            # Utility scripts
├── package.json            # Root package.json with pnpm workspaces
└── README.md              # This file
```

## 🚀 Quick Start

### Prerequisites
- Node.js >= 18.0.0
- pnpm >= 8.0.0
- Docker & Docker Compose

### Installation
```bash
# Install dependencies
make install
# or
pnpm install
```

### Development Commands
```bash
# Start Kafka cluster and services
make up

# Start the CoffeeShop application
make app

# Seed with sample data
make seed

# Stop all services
make down

# Show all available commands
make help
```

## 🎯 What This Demo Shows

1. **Event Production**: CoffeeShop API creates order events
2. **Event Consumption**: Worker processes and enriches orders
3. **Data Persistence**: Orders stored in SQLite for visualization
4. **Kafka Features**: Topics, partitions, consumer groups, lag, schemas

## 🔧 Architecture

```
CoffeeShop API → Kafka Cluster → Orders Worker → SQLite → Kafka UI
     (Producer)                    (Broker)      (Consumer)  (Storage)  (Visualization)
```

## 📝 Notes

- Kafka UI runs outside this repo (separate fork)
- Uses KRaft mode for local development
- Includes optional Schema Registry
- Designed for learning and testing AI pair-programming capabilities

## 🧪 Testing

```bash
# Run all tests
pnpm test

# Run tests for specific app
pnpm --filter orders-api test
pnpm --filter orders-worker test
```

