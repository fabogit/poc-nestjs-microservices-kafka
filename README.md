# poc-nestjs-microservices-kafka

> A polyglot event-driven microservices architecture leveraging NestJS v10 and Apache Kafka (`kafkajs`) to demonstrate hybrid messaging patterns—combining asynchronous event publishing (Fire-and-Forget) with synchronous Request-Response RPC over dedicated reply topics.

**Inception (First Commit):** `2025-01-07` • **Batch / Horizon:** `Batch 2024–2025` • **Architecture Domain:** `Microservices Architecture / API Gateway`

---

## 📌 Architecture & Overview

`nestjs-microservices-kafka` is an architectural reference monorepo composed of three decoupled NestJS applications and a dedicated Kafka container infrastructure. The system models an e-commerce order ingestion and payment processing workflow, illustrating how modern microservices bridge the gap between decoupled pub/sub events and point-to-point RPC over a unified message bus.

```
                              +-------------------------------------------------------------+
                              |                     Docker Host Network                     |
                              |                                                             |
                              |   +--------------------+           +--------------------+   |
                              |   |     Zookeeper      |<--------->|    Apache Kafka    |   |
                              |   |    (Port: 2181)    |           | (Ports: 9092/29092)|   |
                              |   +--------------------+           +---------+----------+   |
                              |                                              ^              |
                              |   +--------------------+                     |              |
                              |   |      Kafdrop       |---------------------+              |
                              |   | (Web UI: Port 9002)|                                    |
                              |   +--------------------+                                    |
                              +-------------------------------------------------------------+
                                                               ^
                                        Event & RPC Topics     |
                         +-------------------------------------+-------------------------------------+
                         |                                     |                                     |
                         v                                     v                                     v
+-----------------------------------+ +-----------------------------------+ +-----------------------------------+
|            api-gateway            | |              billing              | |               auth              |
|          (HTTP REST API)          | |        (Kafka Microservice)       | |        (Kafka Microservice)       |
|                                   | |                                   | |                                   |
|   POST /                          | |   @EventPattern('order_created')  | |   @MessagePattern('get_user')     |
|   - Body: { userId, price }       | |   - Ingests order event           | |   - Receives GetUserReq           |
|                                   | |                                   | |   - Resolves Stripe customer ID   |
|   ClientsModule (KAFKA):          | |   ClientsModule (KAFKA):          | |                                   |
|   - Client: billing (port 9092)   | |   - Client: auth (port 9092)      | |   Transport.KAFKA:                |
|   - emit('order_created', event)  | |   - send('get_user', req)         | |   - Group: 'auth-consumer'        |
|                                   | |   - subscribeToResponseOf(...)    | |   - Resolves via 'get_user.reply' |
+-----------------------------------+ +-----------------------------------+ +-----------------------------------+
```

### Context & Design Motivation

* **Context:** Architectural proof-of-concept designed to evaluate NestJS `@nestjs/microservices` transport capabilities with Apache Kafka. It showcases real-world communication topologies without relying on direct HTTP/gRPC coupling between internal microservices.
* **Hybrid Messaging Patterns:**
  * **Choreography Event Pattern (`emit`):** `api-gateway` publishes `order_created` events asynchronously. The gateway does not block on downstream invoice generation or billing processing.
  * **Request-Response RPC over Kafka (`send`):** `billing` coordinates with `auth` to retrieve customer billing data (`stripeUserId`). NestJS manages the dynamic creation and correlation of Kafka reply topics (`get_user.reply`) using Kafka message headers (`kafka_correlationId`).
  * **Lifecycle-Driven Subscriptions:** Demonstrates the necessity of `subscribeToResponseOf('get_user')` during `OnModuleInit`, ensuring that reply partition listeners are established before incoming traffic triggers RPC queries.

---

## 🛠 Tech Stack

* **Runtime & Framework:** Node.js, TypeScript 5.1, NestJS 10.0 (`@nestjs/core`, `@nestjs/common`, `@nestjs/platform-express`)
* **Transport & Messaging Abstraction:** `@nestjs/microservices` 10.4.15, `kafkajs` 2.2.4
* **Reactive Extensions:** RxJS 7.8
* **Message Broker & Orchestration:**
  * Apache Kafka (Bitnami image, listeners on `9092` external, `29092` internal)
  * Apache ZooKeeper (Bitnami image, port `2181`)
  * Kafdrop (Web UI on port `9002` mapped to container `9000`)
* **Testing & Tooling:** Jest 29.5, Supertest 7.0, ESLint, Prettier, PNPM

---

## ✨ Features & Microservice Boundaries

* **`api-gateway` (Edge Gateway):**
  * Serves external HTTP clients on port `3000`.
  * Encapsulates domain events using a custom-serialized `OrderCreatedEvent`.
  * Emits fire-and-forget order events to the Kafka cluster targeting the `order_created` topic.
* **`billing` (Core Processing Microservice):**
  * Runs exclusively as a Kafka microservice (`billing-consumer` group).
  * Consumes `order_created` events via `@EventPattern`.
  * Triggers distributed RPC requests to `auth` via `authClient.send('get_user', ...)`.
  * Subscribes to customer responses to execute billing actions against simulated Stripe accounts.
* **`auth` (Identity & Account Microservice):**
  * Runs as a Kafka microservice (`auth-consumer` group).
  * Listens for query events via `@MessagePattern('get_user')`.
  * Resolves user IDs (`123`, `345`) to third-party billing identifiers (`stripeUserId`).

### Service Contracts & Message Matrix

| Protocol | Route / Topic | Source | Target | Pattern / Description |
|---|---|---|---|---|
| `HTTP POST` | `/` | Client | `api-gateway` | Accepts JSON payload: `{ "userId": "123", "price": 49.99 }`. |
| `HTTP GET` | `/` | Client | `api-gateway` | Health check returning `"Hello World!"`. |
| `KAFKA TOPIC` | `order_created` | `api-gateway` | `billing` | Asynchronous broadcast of serialized order creation events (`orderId`, `userId`, `price`). |
| `KAFKA TOPIC` | `get_user` | `billing` | `auth` | RPC request payload carrying `{ "userId": "..." }`. |
| `KAFKA TOPIC` | `get_user.reply` | `auth` | `billing` | RPC correlation reply returning user entity (`{ "userId": "...", "stripeUserId": "..." }`). |

---

## 🚀 Getting Started

### Prerequisites

* Node.js `>= 18.0.0`
* `pnpm` (recommended) or `npm`
* Docker & Docker Compose

---

### Installation

Clone the repository and install dependencies inside each service workspace:

```bash
# Clone the repository
git clone https://github.com/fabogit/poc-nestjs-microservices-kafka.git
cd poc-nestjs-microservices-kafka

# Install dependencies for all sub-services
cd api-gateway && pnpm install && cd ..
cd billing && pnpm install && cd ..
cd auth && pnpm install && cd ..
```

---

### 1. Launching Kafka Infrastructure

Start ZooKeeper, Apache Kafka, and Kafdrop using the provided Docker Compose configuration:

```bash
docker compose -f docker/docker-compose.yaml up -d
```

Verify that all containers are healthy:

```bash
docker compose -f docker/docker-compose.yaml ps
```

* **Apache Kafka Broker:** `localhost:9092` (External plaintext listener)
* **ZooKeeper:** `localhost:2181`
* **Kafdrop Web Dashboard:** [http://localhost:9002](http://localhost:9002)

---

### 2. Running the Microservices

Because `billing` establishes RPC reply subscriptions to `auth`, and `api-gateway` targets `billing`, launch the services in bottom-up dependency order using three separate terminal sessions:

#### Terminal 1: Auth Microservice
```bash
cd auth
pnpm run start:dev
```
*Expected log:* `Nest microservice successfully started`.

#### Terminal 2: Billing Microservice
```bash
cd billing
pnpm run start:dev
```
*Expected log:* `Nest microservice successfully started`. Subscribes to `get_user.reply`.

#### Terminal 3: API Gateway
```bash
cd api-gateway
pnpm run start:dev
```
*Expected log:* `Nest application successfully started on port 3000`.

---

### 3. End-to-End Execution & Testing

Trigger an order transaction via `curl` against the API Gateway:

```bash
curl -X POST http://localhost:3000/ \
  -H "Content-Type: application/json" \
  -d '{"userId": "123", "price": 89.95}'
```

#### Expected System Interaction
1. `api-gateway` returns HTTP `201 Created` immediately (fire-and-forget).
2. Kafka receives an event on `order_created`.
3. `billing` ingests the event and dispatches `get_user` to `auth`.
4. `auth` looks up user `123` and returns `stripeUserId: 43234` on `get_user.reply`.
5. `billing` terminal outputs:
   ```text
   Billing user with stripe ID 43234 a price of $89.95
   ```

---

### Running Tests

Execute test suites individually within each service folder:

```bash
# API Gateway unit & e2e tests
cd api-gateway
pnpm test
pnpm run test:e2e

# Billing service tests
cd ../billing
pnpm test
pnpm run test:e2e

# Auth service tests
cd ../auth
pnpm test
pnpm run test:e2e
```

---

## ⚠️ Architectural Observations & Production Considerations

1. **Unbounded RxJS Subscriptions:** In `billing/src/app.service.ts`, RPC calls (`this.authClient.send(...).subscribe(...)`) lack lifecycle timeouts. In production environments, wrap these calls in `firstValueFrom` combined with RxJS `timeout()` to prevent hanging subscriptions if the `auth` cluster experiences latency or partition rebalances.
2. **Dynamic Reply Topics vs Consumer Scalability:** NestJS Kafka RPC relies on a shared reply topic (`get_user.reply`). When horizontally scaling consumer instances with identical group IDs, ensure partition counts match instance allocations or adopt request-reply correlation IDs with partition headers to avoid reply routing collisions.
3. **Configuration Decoupling:** Broker endpoints (`localhost:9092`) are currently hardcoded inside module definitions. Transitioning to `@nestjs/config` with `.env` backing is required prior to containerized or Kubernetes deployments.
4. **Input Validation:** Inbound HTTP requests in `api-gateway` require class-level validation pipes (`class-validator`) to enforce schema integrity before messages reach the Kafka partition queue.

---

## 📄 License & Author

Developed by [@fabogit](https://github.com/fabogit).
