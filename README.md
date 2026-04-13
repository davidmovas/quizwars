# QuizWars

> gRPC microservices backend for an online quiz game — real-time matchmaking, distributed lobbies, and the testing discipline that kept them honest.

**Source code:** [github.com/QuizWars-Ecosystem](https://github.com/QuizWars-Ecosystem) · organization hosting the 9 repositories of the QuizWars backend, shared libraries, protobuf contracts, generated clients, deployment, and documentation.

![Status](https://img.shields.io/badge/Status-Active%20Development-brightgreen?style=flat-square)
![Go](https://img.shields.io/badge/Go-1.24-00ADD8?style=flat-square&logo=go&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-Streaming-4285F4?style=flat-square)
![Redis](https://img.shields.io/badge/Redis-Cluster-DC382D?style=flat-square&logo=redis&logoColor=white)
![NATS](https://img.shields.io/badge/NATS-pub%2Fsub-27AAE1?style=flat-square&logo=natsdotio&logoColor=white)
![Consul](https://img.shields.io/badge/Consul-Service%20Discovery-F24C53?style=flat-square&logo=consul&logoColor=white)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-Jaeger-425CC7?style=flat-square&logo=opentelemetry&logoColor=white)
![Prometheus](https://img.shields.io/badge/Prometheus-Metrics-E6522C?style=flat-square&logo=prometheus&logoColor=white)

---

## Contents

- [The Problem](#the-problem)
- [Overview](#overview)
- [Architecture](#architecture)
  - [System Overview](#system-overview)
  - [Lobby Service — Internals](#lobby-service--internals)
  - [Distributed Lobby Stream Coordination](#distributed-lobby-stream-coordination)
- [Services](#services)
- [The Lobby Service — Deep Dive](#the-lobby-service--deep-dive)
  - [Why the Lobby Is the Hard One](#why-the-lobby-is-the-hard-one)
  - [The State Machine](#the-state-machine)
  - [Matchmaking — Filter and Score per Mode](#matchmaking--filter-and-score-per-mode)
  - [Redis Cluster as Shared State](#redis-cluster-as-shared-state)
  - [Distributed Locking and Optimistic Versioning](#distributed-locking-and-optimistic-versioning)
  - [Cluster-Aware Parallel MGet](#cluster-aware-parallel-mget)
  - [NATS for Cross-Instance Stream Relay](#nats-for-cross-instance-stream-relay)
- [Shared Foundation — `go-common`](#shared-foundation--go-common)
- [Observability & Deployment](#observability--deployment)
- [Testing Discipline](#testing-discipline)
  - [Integration Test Framework](#integration-test-framework)
  - [Custom gRPC Load-Test Framework](#custom-grpc-load-test-framework)
  - [Why I Wrote More Tests Than Service Code](#why-i-wrote-more-tests-than-service-code)
- [Protobuf & Code Generation](#protobuf--code-generation)
- [Documentation — the Team Handbook](#documentation--the-team-handbook)
- [Tech Stack](#tech-stack)
- [What I Learned](#what-i-learned)
- [Status](#status)

---

## The Problem

A trivia game looks trivial from the outside. A player opens the app, picks a mode, hits "Play", and ends up in a lobby with other humans. From the inside, every step of that flow is a distributed-state problem in disguise. *Where* does the lobby live? *Which* service instance owns its state? What happens when two players hit "Join" simultaneously on the same lobby from two different gRPC connections terminated on two different backend instances? What happens when the lobby fills up mid-join and one of the two players needs to be bounced to a new one? What happens when a slow player's stream is subscribed on Instance B but the lobby is being driven by Instance A? How do you *test* any of this without a dozen clients and a reproducible stopwatch?

These are the kinds of failures that unit tests never catch — not because unit tests are bad, but because the bugs that matter in real-time multiplayer are concurrency bugs, ordering bugs, and cross-instance coordination bugs. They only show up under load, across instances, with real state. QuizWars was the project where I stopped treating integration and load testing as an afterthought and started treating them as first-class engineering products — which is how the codebase ended up with **two custom test frameworks** sitting next to the services they exercise.

---

## Overview

QuizWars is a backend for an online trivia game, built as a **multi-module Go monorepo** coordinated through `go.work`. Five gRPC services sit behind an API gateway, share a single protobuf contract, and coordinate through **Consul** for discovery, **Redis Cluster** for hot state, and **NATS** for cross-instance pub/sub. Observability is wired from day one: OpenTelemetry traces to Jaeger, Prometheus metrics on dedicated HTTP ports, Zap structured logs. The backend is **entirely mine**; a **Kotlin Android client** was planned to talk to the API gateway over gRPC, and this repository ships the generated Kotlin client bindings alongside the Go ones.

The star of the codebase is the **lobby service**. It is the service where all the interesting concurrency lives: matchmaking, distributed state, server-streaming RPCs, state machines, and the cross-instance coordination that makes "join lobby" work regardless of which backend instance the player's connection lands on. It is also the service that taught me that for a system like this the test framework matters more than the service code, which is why two of the 15 repositories in the organization are custom test frameworks — one for integration, one for load — both tailored specifically to the lobby's behaviour.

This README is the technical tour of the backend. Each section below links to a specific chunk of the real code in `github.com/QuizWars-Ecosystem`.

---

## Architecture

Three diagrams: a zoomed-out view of the services, a zoomed-in view of the lobby service internals, and a sequence diagram for the distributed stream coordination — the single most interesting idea in the project.

### System Overview

Five gRPC services behind one gateway, Consul for service discovery, Redis Cluster for hot state, NATS for cross-instance lobby events, and a dedicated observability stack split across three pipelines — traces, metrics, and logs — all joined to a single shared monitoring network.

```mermaid
%%{init: {'theme':'dark', 'themeVariables': {'fontSize':'14px', 'fontFamily':'Inter, system-ui, sans-serif'}}}%%
flowchart LR
    Client[Kotlin Android Client<br/>planned · gRPC]

    GW[API Gateway<br/>gRPC entry point]

    subgraph Services["Backend Services — go.work monorepo"]
        direction TB
        Users[Users Service<br/>auth · profile · JWT]
        Quest[Questions Service<br/>catalog · categories]
        Lobby[Lobby Service<br/>matchmaking · state<br/>server streaming]
        Admin[Admin Panel<br/>Go + SSR web UI]
    end

    subgraph Stateful["Stateful Layer"]
        direction TB
        Redis[(Redis Cluster<br/>lobby state · ZSETs<br/>redsync locks)]
        NATS[/NATS<br/>lobby.updates.ID<br/>cross-instance relay/]
        PG[(PostgreSQL<br/>users · questions)]
    end

    Consul[Consul<br/>service discovery]

    subgraph Obs["Observability Stack · shared monitoring network"]
        direction TB
        OTel[OTel Collector<br/>OTLP gRPC pivot]
        Jaeger[Jaeger<br/>distributed traces]
        Prom[Prometheus<br/>metrics scraper]
        Loki[Loki<br/>log aggregation]
        Promtail[Promtail<br/>Docker log shipper]
        Grafana[Grafana<br/>unified dashboards<br/>logs + metrics]
    end

    Client ==> GW
    GW --> Users
    GW --> Quest
    GW --> Lobby
    GW --> Admin
    Lobby --> Redis
    Lobby <--> NATS
    Users --> PG
    Quest --> PG
    Admin --> Users
    Admin --> Quest
    Admin --> Lobby

    Services -. register .-> Consul
    Services -. OTLP .-> OTel
    Services -. /metrics .-> Prom
    Services -. stdout .-> Promtail
    OTel --> Jaeger
    Promtail --> Loki
    Grafana --> Loki
    Grafana --> Prom

    classDef client fill:#0f172a,stroke:#64748b,color:#e2e8f0,stroke-width:2px
    classDef gateway fill:#581c87,stroke:#c084fc,color:#f3e8ff,stroke-width:3px
    classDef svc fill:#14532d,stroke:#4ade80,color:#dcfce7,stroke-width:2px
    classDef state fill:#7f1d1d,stroke:#f87171,color:#fee2e2,stroke-width:2px
    classDef discovery fill:#1e3a8a,stroke:#60a5fa,color:#dbeafe,stroke-width:2px
    classDef obs fill:#713f12,stroke:#facc15,color:#fef9c3,stroke-width:2px

    class Client client
    class GW gateway
    class Users,Quest,Lobby,Admin svc
    class Redis,NATS,PG state
    class Consul discovery
    class OTel,Jaeger,Prom,Loki,Promtail,Grafana obs
```

### Lobby Service — Internals

Inside a single lobby-service instance. Every gRPC streaming call lands on the `Handler`, which orchestrates `Store`, `Matcher`, `Waiter`, and `StreamManager`. The `Waiter` runs a per-lobby goroutine with a ticker that drives a five-state machine until the lobby is ready, expired, or dead. The `StreamManager` is split into two halves — local streams for lobbies owned by this instance, and remote streams subscribed via NATS.

```mermaid
%%{init: {'theme':'dark', 'themeVariables': {'fontSize':'14px', 'fontFamily':'Inter, system-ui, sans-serif'}}}%%
flowchart TB
    JL[gRPC JoinLobby<br/>server streaming RPC]

    H[Handler<br/>internal/apis/handler]

    subgraph Components["Lobby-Service Components"]
        direction LR
        M[Matcher<br/>FilterLobbies · SelectBestLobby<br/>per-mode scorers]
        W[Waiter<br/>per-lobby goroutine<br/>ticker + 5-state machine]
        SM[StreamManager<br/>localStreams + remoteStreams<br/>NATS subscriber]
        S[Store<br/>Redis Cluster<br/>redsync mutex<br/>optimistic versions]
    end

    subgraph Ext["External"]
        direction TB
        Redis[(Redis Cluster<br/>lobby:ID · lobby:active:MODE)]
        NATS[/NATS<br/>lobby.updates.ID/]
    end

    JL --> H
    H --> M
    H --> S
    H --> W
    H --> SM
    W --> S
    W --> SM
    SM <--> NATS
    S --> Redis

    classDef rpc fill:#0f172a,stroke:#64748b,color:#e2e8f0,stroke-width:2px
    classDef handler fill:#581c87,stroke:#c084fc,color:#f3e8ff,stroke-width:3px
    classDef component fill:#14532d,stroke:#4ade80,color:#dcfce7,stroke-width:2px
    classDef ext fill:#7f1d1d,stroke:#f87171,color:#fee2e2,stroke-width:2px

    class JL rpc
    class H handler
    class M,W,SM,S component
    class Redis,NATS ext
```

### Distributed Lobby Stream Coordination

The single most interesting idea in the project. Two players join the same lobby through two different gRPC connections, terminating on two different backend instances behind the load balancer. The lobby is *owned* by whichever instance created it — its `Waiter` goroutine runs there. Both players need to see exactly the same updates in exactly the same order, without either instance becoming a single point of failure. The solution is a split between local broadcasts for the owning instance and NATS-relayed broadcasts for every other instance.

```mermaid
%%{init: {'theme':'dark', 'themeVariables': {'fontSize':'14px', 'fontFamily':'Inter, system-ui, sans-serif'}}}%%
sequenceDiagram
    participant PA as Player A
    participant I1 as Instance 1 · owner
    participant NATS as NATS · lobby.updates.ID
    participant I2 as Instance 2 · relay
    participant PB as Player B

    Note over PA,PB: Lobby created on Instance 1 by Player A<br/>Waiter goroutine starts there
    PA->>I1: JoinLobby (stream)
    I1->>I1: create lobby · RegisterStream (local)
    I1->>I1: go waiter.WaitForLobbyFill

    Note over PA,PB: Player B hits LB · lands on Instance 2
    PB->>I2: JoinLobby (stream)
    I2->>I2: GetTopLobbies from Redis · find existing
    I2->>I2: AddPlayer (redsync mutex)
    I2->>I2: RegisterStreamWithSubscription
    I2->>NATS: Subscribe lobby.updates.ID

    Note over I1,NATS: Waiter on Instance 1 ticks · state becomes READY
    I1->>I1: determineState → READY
    I1->>PA: Send local stream (in-process)
    I1->>NATS: Publish lobby.updates.ID
    NATS->>I2: Deliver to subscriber
    I2->>PB: Send remote stream

    Note over PA,PB: Both players see the same STATUS_READY<br/>within one tick, neither instance is a SPOF
```

---

## Services

Five Go services live in the monorepo. Four of them — users, questions, lobby, admin-panel — follow the same internal skeleton `internal/{apis, config, metrics, models, server}`, which is a shape I carry across projects. The fifth is the gateway.

| Service | Responsibility | Notes |
|---|---|---|
| **`api-gateway`** | Single gRPC entry point, routes to downstream services via Consul-resolved addresses. | Wraps per-route auth and rate-limit middleware from `go-common/grpcx`. |
| **`users-service`** | Authentication, profile, rating, categories. JWT issuance. | PostgreSQL via `go-common/dbx`. |
| **`questions-service`** | Question catalogue, categories, multilingual content. | PostgreSQL via `go-common/dbx`. |
| **`lobby-service`** | **Matchmaking, lobby state, server-streaming lobby updates, distributed coordination.** | Redis Cluster + NATS + redsync. See the deep dive below. |
| **`admin-panel`** | Back-office surface — manage users, questions, lobbies, sessions. Go backend with a **server-rendered web UI** under `ui/{components, layouts, modules, pages}`. | Not a separate SPA — one Go binary serves both the API and the rendered HTML via `internal/render`. |

---

## The Lobby Service — Deep Dive

### Why the Lobby Is the Hard One

Users and questions are CRUD. The interesting parts of their code are the database access layer and the auth pipeline. The *lobby* service is where the system stops being a request/response backend and becomes a real-time distributed state machine — and it does so under three simultaneous constraints:

1. **Player connections are server-streaming gRPC calls that live for minutes.** Closing one means kicking a player out of a lobby they were about to match into.
2. **A lobby is a piece of state that needs to exist in exactly one logical place**, but the players whose streams are subscribed to it can land on any of the lobby-service instances behind the load balancer.
3. **Joining a lobby is a read-modify-write operation** over shared state that needs to be atomic against both other instances *and* against the lobby's own state machine which may be mutating it from a background goroutine.

Solving these three together is the whole design problem. The rest of this section walks through how.

### The State Machine

Every live lobby is driven by a **`Waiter`** — a goroutine that runs a ticker loop, re-reads the lobby from Redis on every tick, computes its current state, and dispatches to the right handler. States are terminal except for `Waiting`: once a lobby transitions to `Ready`, `Expired`, `Inactive`, or `Error`, the goroutine exits and the loop ends.

```go
// internal/apis/lobby/state.go
type State string

const (
    StateWaiting  State = "waiting"
    StateReady    State = "ready"
    StateExpired  State = "expired"
    StateInactive State = "inactive"
    StateError    State = "error"
)

func (w *Waiter) determineState(lobby *models.Lobby) State {
    playerCount := int16(len(lobby.Players))
    switch {
    case time.Now().After(lobby.ExpireAt):
        return StateExpired
    case playerCount == 0 && time.Since(lobby.CreatedAt) > w.getMaxLobbyWait():
        return StateInactive
    case w.isLobbyReady(lobby, playerCount):
        return StateReady
    default:
        return StateWaiting
    }
}

func (w *Waiter) isLobbyReady(lobby *models.Lobby, playerCount int16) bool {
    if playerCount < lobby.MinPlayers {
        return false
    }
    isFull        := playerCount >= lobby.MaxPlayers
    minWaitPassed := time.Since(lobby.LastJoinedAt) >= w.getMinReadyDuration()
    return isFull || minWaitPassed
}
```

`isLobbyReady` encodes a subtle UX rule: a lobby is ready to start if it has enough players **and** *either* it is full *or* enough time has passed since the last player joined. The second condition prevents a lobby from starting the instant the last player clicks Join — it gives the UI a breathing moment to render "matching..." before the match kicks off. Small, but players notice when you skip it.

The ticker loop itself is the skeleton that drives everything:

```go
// internal/apis/lobby/waiter.go (simplified)
func (w *Waiter) WaitForLobbyFill(ctx context.Context, lobby *models.Lobby) {
    ticker := time.NewTicker(w.getTickerTimeout())
    defer ticker.Stop()

    for {
        select {
        case <-ticker.C:
            updated, err := w.store.GetLobby(ctx, lobby.ID)
            if err != nil {
                _ = w.handleState(ctx, StateError, lobby)
                return
            }
            state := w.determineState(updated)
            if err = w.handleState(ctx, state, updated); err != nil {
                return
            }
            if state != StateWaiting {
                return
            }
        case <-ctx.Done():
            return
        }
    }
}
```

Note the re-fetch on every tick. The `Waiter`'s in-memory view of the lobby is never trusted — the canonical state is always Redis. That matters because while the `Waiter` is asleep between ticks, other lobby-service instances may have added players to the same lobby via `store.AddPlayer`, and the `Waiter` needs to see those additions.

### Matchmaking — Filter and Score per Mode

Matchmaking is split into two functions, **`FilterLobbies`** (a hard predicate — which lobbies are even eligible for this player?) and **`SelectBestLobby`** (a soft ranking — of the eligible ones, which is best?). Both dispatch to a **per-mode scorer**, because a ranked mode cares about rating closeness while a casual mode cares about fill speed, and baking that into one scorer would be wrong.

```go
// internal/apis/matchmaking/matcher.go
type Matcher struct {
    lobbyScorer *matcher.LobbyScorer
}

func (m *Matcher) FilterLobbies(mode string, lobbies []*models.Lobby, player *models.Player) []*models.Lobby {
    scorer := m.lobbyScorer.GetScorer(mode)
    result := make([]*models.Lobby, 0, len(lobbies))
    for _, l := range lobbies {
        if scorer.Filter(l, player) {
            result = append(result, l)
        }
    }
    return result
}

func (m *Matcher) SelectBestLobby(mode string, lobbies []*models.Lobby, player *models.Player) *models.Lobby {
    if len(lobbies) == 0 {
        return nil
    }
    scorer := m.lobbyScorer.GetScorer(mode)
    var (
        bestLobby *models.Lobby
        bestScore = math.Inf(-1)
    )
    for _, lobby := range lobbies {
        if score := scorer.Score(lobby, player); score > bestScore {
            bestLobby = lobby
            bestScore = score
        }
    }
    return bestLobby
}
```

### Redis Cluster as Shared State

Redis holds three things for every lobby:

- **`lobby:ID`** — the full JSON blob of the lobby, with a TTL equal to its expiry
- **`lobby:active:MODE`** — a Redis sorted set per mode; every active lobby for that mode lives here, scored by a mode-specific scoring function so the matcher can pull "top N" efficiently
- **`lobby:version:ID`** — an integer version counter used for optimistic concurrency

The score on the ZSET is computed by the same per-mode scorer that matchmaking uses, so the ordering Redis returns is already ranked — there is no second pass. Writes to all three keys happen inside a single `TxPipeline` with a matching TTL so nothing outlives the lobby itself.

### Distributed Locking and Optimistic Versioning

Adding a player to a lobby is the most delicate operation in the service. It has to be atomic, it has to be safe against concurrent additions from other instances, and it has to fail fast when the lobby is already full or has been removed under its feet. The solution layers two techniques on top of each other: **redsync** for distributed mutual exclusion, and **optimistic version checks** for safe writes.

```go
// internal/apis/store/store.go
func (s *Store) AddPlayer(ctx context.Context, lobbyID string, player *models.Player) error {
    lockKey := fmt.Sprintf(mutexLobbyKey, lobbyID) // "{lobby:%s}" — hash-tag for cluster

    mutex := s.redsync.NewMutex(lockKey,
        redsync.WithExpiry(5*time.Second),
        redsync.WithTries(3),
        redsync.WithRetryDelayFunc(func(n int) time.Duration {
            return time.Duration(100+rand.Intn(200)) * time.Millisecond
        }),
    )

    if err := mutex.LockContext(ctx); err != nil {
        return err
    }
    defer func() { _, _ = mutex.UnlockContext(ctx) }()

    lobby, err := s.GetLobby(ctx, lobbyID)
    if err != nil {
        return err
    }
    if ok := lobby.AddPlayer(player); !ok {
        return errors.New("failed to add player to lobby")
    }
    return s.AtomicUpdateLobby(ctx, lobby)
}
```

Three design points in those thirty lines:

1. **The mutex key uses a Redis Cluster hash tag `{lobby:%s}`.** Without the curly braces, redsync would try to acquire the lock on a key that might route to a different slot than the lobby itself, which is an undefined behaviour trap in Redis Cluster. The hash tag pins the lock into the same slot as `lobby:ID`.
2. **The retry policy is randomized exponential backoff** — 100–300ms jitter × 3 tries. This matters under load: ten players joining the same lobby simultaneously will collide on the lock, and the jitter prevents a thundering herd of retries on the same tick.
3. **`AtomicUpdateLobby` still performs an optimistic version check** even though we hold the mutex. Belt and braces: if somehow the mutex fails in an unexpected way (e.g., partial cluster failure), the version check is a second line of defence — stale writes are refused, not silently accepted.

The version bump happens inside `lobby.AddPlayer` itself, which also recomputes average rating and merges categories, so the write is one coherent step:

```go
// internal/models/models.go
func (l *Lobby) AddPlayer(player *Player) bool {
    if int16(len(l.Players)) >= l.MaxPlayers {
        return false
    }
    l.Players      = append(l.Players, player)
    l.AvgRating    = countAvgRating(l.Players)
    l.Categories   = mergeCategories(l.Categories, player.Categories)
    player.JoinedAt  = time.Now()
    l.LastJoinedAt   = time.Now()
    l.Version++
    return true
}
```

### Cluster-Aware Parallel MGet

When the matcher asks for the top N lobbies for a mode, the store reads the IDs from the ZSET and then needs to MGET the full lobby blobs. On a single Redis node this is one call. On Redis Cluster, MGET can only touch keys that live in the **same slot**, so a naive implementation either falls back to N separate GETs or crashes with `CROSSSLOT`. The store instead groups keys by slot, runs parallel MGets across the slots, and merges the results:

```go
// internal/apis/store/store.go (simplified)
func (s *Store) loadLobbiesByIDs(ctx context.Context, mode string, ids []string) ([]*models.Lobby, error) {
    // 1. Group keys by their Redis Cluster slot.
    slotMap := make(map[int64][]string)
    for _, id := range ids {
        key := fmt.Sprintf(lobbyKey, id) // "lobby:ID"
        slot, err := s.db.ClusterKeySlot(ctx, key).Result()
        if err != nil {
            return nil, err
        }
        slotMap[slot] = append(slotMap[slot], key)
    }

    // 2. Run one MGet per slot, in parallel.
    var (
        wg       sync.WaitGroup
        resultCh = make(chan []redisData, len(slotMap))
        errCh    = make(chan error, 1)
    )
    for _, slotKeys := range slotMap {
        keys := append([]string(nil), slotKeys...)
        wg.Add(1)
        go func(keys []string) {
            defer wg.Done()
            values, err := s.db.MGet(ctx, keys...).Result()
            if err != nil {
                select { case errCh <- err: default: }
                return
            }
            pairs := make([]redisData, 0, len(keys))
            for i, val := range values {
                pairs = append(pairs, redisData{Key: keys[i], Val: val})
            }
            resultCh <- pairs
        }(keys)
    }
    wg.Wait()
    close(resultCh)

    // 3. Merge, skip missing, and sweep broken ZSET entries in a deferred cleanup.
    // ...
}
```

The deferred cleanup at the end is a self-heal: when a lobby's TTL has expired and its `lobby:ID` blob is already gone but its entry in `lobby:active:MODE` hasn't been removed yet, the read path notices the nil value and schedules a `ZREM` to remove the stale reference. The ZSET never accumulates ghost entries.

### NATS for Cross-Instance Stream Relay

Here is the bit that ties the whole thing together. The lobby service runs **N instances behind a load balancer**. A player's gRPC `JoinLobby` stream can land on any of them. But every *lobby* has exactly one owner — the instance where it was created and whose `Waiter` drives its state machine. Getting updates from the owner to a player subscribed on a different instance is the job of NATS.

The `StreamManager` maintains two maps:

```go
// internal/apis/streamer/streamer.go
type StreamManager struct {
    ns            *nats.Conn
    mu            sync.RWMutex
    localStreams  map[string]map[string]grpc.ServerStreamingServer[lobbyv1.LobbyStatus]
    remoteStreams map[string]map[string]grpc.ServerStreamingServer[lobbyv1.LobbyStatus]
    store         *store.Store
    logger        *zap.Logger
}
```

- **`localStreams`** — for lobbies owned by this instance (this is the instance the player connects through **and** the instance the lobby was created on)
- **`remoteStreams`** — for lobbies owned by some *other* instance, with a NATS subscription that relays every update into the local stream

The handler picks the right registration method based on whether the lobby was just created here or was discovered in the Redis pool. When it was just created, the `Waiter` runs locally, and the stream is registered on `localStreams`. When the player is joining a pre-existing lobby, the stream is registered on `remoteStreams` and a NATS subscription is set up:

```go
// internal/apis/streamer/streamer.go
func (s *StreamManager) RegisterStreamWithSubscription(
    ctx context.Context,
    lobbyID, playerID string,
    stream grpc.ServerStreamingServer[lobbyv1.LobbyStatus],
) {
    s.mu.Lock()
    if s.remoteStreams[lobbyID] == nil {
        s.remoteStreams[lobbyID] = make(map[string]grpc.ServerStreamingServer[lobbyv1.LobbyStatus])
    }
    s.remoteStreams[lobbyID][playerID] = stream
    s.mu.Unlock()

    subject := fmt.Sprintf(updatesLobbyChannelKey, lobbyID) // "lobby.updates.%s"

    subscription, err := s.ns.Subscribe(subject, func(msg *nats.Msg) {
        var status lobbyv1.LobbyStatus
        if err := json.Unmarshal(msg.Data, &status); err != nil {
            return
        }
        _ = stream.Send(&status)
    })
    if err != nil {
        return
    }

    // Clean up the subscription when the stream closes.
    go func() {
        <-ctx.Done()
        _ = subscription.Unsubscribe()
        s.mu.Lock()
        delete(s.remoteStreams[lobbyID], playerID)
        if len(s.remoteStreams[lobbyID]) == 0 {
            delete(s.remoteStreams, lobbyID)
        }
        s.mu.Unlock()
    }()
}
```

Every state change on the owning instance calls both local broadcast *and* NATS publish:

```go
// internal/apis/lobby/state.go
func (w *Waiter) broadcastStatus(lobbyID string, status *lobbyv1.LobbyStatus) {
    w.streamer.BroadcastLobbyUpdate(lobbyID, status)        // in-process push
    _ = w.streamer.PublishLobbyStatus(lobbyID, status)      // NATS fan-out
}
```

The result is exactly the architecture the player experience requires: **single writer per lobby, many readers anywhere**. The owning instance is the only one that mutates the state machine; every other instance is a transparent relay. There is no single point of failure for the *player's stream* — if the relay instance dies, the load balancer reroutes the reconnecting player onto another instance, which re-subscribes to the same NATS subject and picks up where the previous one left off.

---

## Shared Foundation — `go-common`

Seven services, one shared Go library. `go-common/pkg/` is not a dumping ground for utilities — it is a deliberately designed foundation that every service imports from, so none of them reinvent service bootstrap, config loading, observability wiring, or gRPC middleware. Fourteen packages:

| Package | Purpose |
|---|---|
| **`abstractions`** | `Server` interface + hot-reload `ConfigSubscriber[T]` that every service implements. Makes all services interchangeable at the lifecycle layer. |
| **`config`** | Typed config manager with live reload via Viper + per-section subscribers. Each component (logger, handler, waiter, matcher) reconfigures itself on change without a restart. |
| **`consul`** | Service registration, deregistration, and health check wiring. Every service calls `consul.RegisterService()` on start. |
| **`clients`** | Shared gRPC, Redis Cluster, and NATS client factories with sane defaults and telemetry hooks. |
| **`dbx`** | Custom Postgres layer with query builder, typed scanning, and cursor-based pagination. Same foundation I use across projects. |
| **`grpcx`** | gRPC middleware: metrics interceptor, auth, rate limit, recovery, OTel tracing. |
| **`jwt`** | Token issuance, parsing, and validation shared between users-service and the gateway. |
| **`log`** | Zap-backed structured logging with config hot-reload. |
| **`testing`** | Shared test helpers: testcontainers factories (Postgres, Redis Cluster, NATS), fake data, test-time config loader. |
| **`error`** | Typed service errors mapped to gRPC status codes. |
| **`net`, `resolver`** | Listener and Consul-aware gRPC resolver helpers. |
| **`slices`, `uuidx`** | Small functional helpers for the patterns that come up everywhere. |

The pattern each service's `main.go` follows is always the same four lines: load config, build the server (which internally assembles every component from `go-common`), install a signal handler, call `Start`. The service-specific code lives entirely in its `internal/` tree; `main.go` is twenty lines.

---

## Observability & Deployment

Observability is wired as **three independent `docker-compose` stacks** under `deployment/compose/dev/`, all joined to the same `qw_dev_monitoring-net` network so the observability layer can stay up while services are rebuilt, restarted, and scaled underneath it. Two environments are defined — `compose/dev/` for local work and `compose/stage/` for the staging server — with per-service compose files kept separate from the infrastructure compose files so each can be managed independently.

| Pipeline | Stack | How it works |
|---|---|---|
| **Traces** | OpenTelemetry Collector → Jaeger | Services export OTLP gRPC traces to the collector on `:4317`; the collector fans them out to Jaeger (UI on `:16686`). The collector is the pivot, not a direct wire — swapping Jaeger for another backend is a one-file config change. |
| **Metrics** | Prometheus → Grafana | Every service exposes a dedicated `/metrics` HTTP endpoint (via `promhttp` + `go-grpc-prometheus` interceptors); Prometheus scrapes on a schedule; Grafana renders dashboards on top of the scraped data. |
| **Logs** | Promtail → Loki → Grafana | Promtail mounts the Docker socket, tails every container's stdout, ships structured lines into Loki; Grafana reads Loki and Prometheus side-by-side, which means a single dashboard can correlate *"this latency spike"* with *"these exact log lines"* without jumping tools. |
| **Discovery** | Consul | Every service self-registers on startup and deregisters on shutdown through `go-common/pkg/consul`; the gateway resolves downstream addresses from Consul rather than hard-coded host:port pairs. |

The split between `logging`, `metrics` and `telemetry` compose files matters more than it sounds: it means I can iterate on a service, down it, rebuild its image, and bring it back up without touching the observability stack — which is exactly the workflow you want when you are trying to debug a concurrency bug with the logs, traces and metrics all streaming continuously.

---

## Testing Discipline

This is where the project earns its weight. Traditional Go unit tests are necessary but not sufficient for a real-time multiplayer backend: the bugs that actually matter — race conditions between lobbies, cross-instance relay ordering, matcher scoring under skewed player distributions, Redis Cluster partial failures — only show up in multi-client scenarios against real infrastructure. Writing `go test ./...` against mocked stores is security theatre. So I didn't.

I wrote **two custom test frameworks** instead, and over the lifetime of the lobby service I spent more time in them than in the service code itself.

### Integration Test Framework

Lives in `lobby-service/tests/integration_tests/`. It is not a test file — it is a miniature testing product tailored to the lobby's behaviour, built on `testcontainers-go` and wired directly into the service's real server lifecycle.

**Bootstrap — real infrastructure, every time.** Each test run spins up a genuine NATS container **and** a genuine Redis Cluster (not a single Redis, a full cluster with configurable masters and replicas) before the service is even started. This is the only way to exercise the slot-aware parallel MGet in the store and the redsync hash-tag locks for real:

```go
// lobby-service/tests/integration_tests/bootstrap.go (simplified)
func prepareInfrastructure(
    ctx context.Context,
    t *testing.T,
    cfg *config.TestConfig,
    runServerFn runServerFn,
) {
    natsContainer, err := containers.NewNATSContainer(ctx, cfg.NATS)
    require.NoError(t, err)
    defer testcontainers.CleanupContainer(t, natsContainer)

    clusterContainer, err := containers.NewRedisClusterContainers(ctx, cfg.Redis)
    require.NoError(t, err)
    defer testcontainers.CleanupContainer(t, clusterContainer)

    // Wire the cluster's exposed ports back into the service config
    // so the real server bootstraps against real infrastructure.
    totalNodes := cfg.Redis.Masters + cfg.Redis.Replicas*cfg.Redis.Masters
    exposedPorts := make([]string, totalNodes)
    for i := 0; i < totalNodes; i++ {
        exposedPorts[i] = fmt.Sprintf(":%d", 7000+i)
    }
    cfg.ServiceConfig.Redis.URLs = exposedPorts
    runServerFn(t, cfg)
}
```

**Test modules — reusable, per-feature.** Instead of one monolithic test file, the framework splits into feature modules under `modules/`: `lobby.go`, `multi_lobby.go`, `values.go`, `helpers.go`. `multi_lobby.go` is where the interesting tests live — scenarios with multiple simultaneous lobbies of different modes where the matcher must behave correctly under cross-lobby interference.

**End-to-end scale.** The suite I run before every meaningful change spins up **3 lobby-service instances** against a **16-node Redis Cluster**, generates **10,000 synthetic players** with up to 10 question categories each and a rating anywhere in [0, 10,000], and distributes them across **6 real game modes** (`battle`, `blitz`, `classic`, `duel`, `mega`, `team`) plus a `default` matching profile used as a fallback. The request phase alone — all 10,000 players concurrently hitting the lobby service — runs for **169.8 seconds**. The full test including Redis Cluster bootstrap, matchmaker analysis, lobby waits, cleanup, and HTML report rendering completes in **409.7 seconds**. End-to-end test coverage of the lobby-service packages sits comfortably above 90% — not because I was chasing a number, but because the matchmaker has too many branches for partial coverage to be trustworthy.

**The HTML report — debugging at a glance.** After every run, the framework renders its seven Go HTML templates into one self-contained report in `tests/reports/`. A red bar is not a useful signal for a distributed matchmaker — *"here is the lobby state at the moment of failure, here are the scoring decisions, here are the players that did not match, here is why"* is. What follows is a walkthrough of that report from an actual run against 10,000 simulated players.

**1. Test configuration and matchmaking heatmap.**

![Test Configuration](showcases/lobby-1.png)

At the top of every report: the parameters of the run itself — 3 service instances, 16 Redis nodes, 10,000 players, up to 10 categories per player, max rating 10,000 — followed by a **matchmaking configuration heatmap**. Every row is a game mode; every column is a matchmaking parameter — weights for rating closeness, category overlap, and lobby fill level, plus a hard cap on the maximum allowable rating difference and a minimum number of shared categories. The heatmap shows all seven modes at once so the entire matchmaking surface is visible on one screen, side by side, which is the only way to notice when one mode's weights silently drifted out of the range the others occupy.

**2. Summary statistics.**

![Summary Statistics](showcases/lobby-2.png)

Aggregate metrics for the run — total duration, request-phase duration, lobbies created, lobbies completed by status, match conditions satisfied, and throughput. This is the first block I look at after a failed run; every field answers a specific question I needed during debugging, which is why there are so many of them.

**3. Players per mode.**

![Players per Mode](showcases/lobby-3.png)

The player generator distributes the 10,000 synthetic players across the six real game modes (`battle`, `blitz`, `classic`, `duel`, `mega`, `team`) according to configurable weights, and this panel is how I verify the distribution came out as expected before I trust any downstream numbers. Colour corresponds to mode; width corresponds to share.

**4. Per-mode lobby details table.**

![Lobby Details Table](showcases/lobby-4.png)

Tabbed per mode, with one row per lobby and nine columns per row: `Lobby ID`, `Match %` (how well the players in the lobby match each other on the mode's weighted criteria), `Players X/N` (current vs. max at the moment the test concluded), average / min / max rating, the set of question-category IDs common to every player in the lobby, `Wait Time` (dashed if under a second), final lobby status (`Started`, `Wait`, `Error`, `Expired`), and an `Actions` column with a per-lobby *View Details* button. This is the table I sort by `Match %` ascending to find the lobbies that ended up worst, which is where matchmaker regressions always surface first.

**5. Lobby details modal.**

![Lobby Details Modal](showcases/lobby-5.png)

Clicking *View Details* on any row opens a modal with the full picture for that single lobby: every player in it, the categories each player brought in, the intersection (categories common to the whole lobby) separated from each player's uniques, and a final **match-conditions block** showing which of the mode's hard and soft criteria were satisfied and which were not. This is what turns *"one failing test"* into *"a specific reproducible hypothesis about why matchmaking failed"* — which is the only thing that actually ships fixes.

This report is the reason I trust the lobby service. It is also the reason the testing work dwarfed the service work.

### Custom gRPC Load-Test Framework

Lives in `load-tests/units/`. This is a **bespoke gRPC load-testing framework** written from scratch in Go, not a Vegeta wrapper, not a k6 script, not a ghz plugin. It has a dual-mode runner, a scenario registry with **DAG-based dependencies between scenarios**, and three report formats.

**Dual-mode runner.** Either run a fixed number of requests bounded by a semaphore, or run for a fixed duration with optional RPS limiting via a ticker. Per-request timeouts are enforced through `context.WithTimeout`, results are aggregated under a mutex, and errors are bucketed by message text so that a thousand "unauthorized" errors collapse into one line in the report.

```go
// load-tests/units/runner/runner.go (simplified)
func RunScenario(scenario func(ctx context.Context) error, cfg Config) Result {
    var mu sync.Mutex
    result := Result{Errors: map[string]int{}}
    sem := make(chan struct{}, cfg.Concurrency)
    var wg sync.WaitGroup

    // Mode 1: fixed-request
    if cfg.Requests > 0 {
        for i := 0; i < cfg.Requests; i++ {
            wg.Add(1)
            sem <- struct{}{}
            go func() {
                defer func() { <-sem; wg.Done() }()
                runOneRequest(scenario, cfg, &result, &mu)
            }()
        }
        wg.Wait()
        return result
    }

    // Mode 2: duration + optional RPS ticker
    if cfg.Duration > 0 {
        var ticker *time.Ticker
        if cfg.RateLimit > 0 {
            ticker = time.NewTicker(time.Second / time.Duration(cfg.RateLimit))
            defer ticker.Stop()
        }
        done := time.After(cfg.Duration)
    loop:
        for {
            select {
            case <-done:
                break loop
            default:
                if cfg.RateLimit > 0 {
                    <-ticker.C
                }
                sem <- struct{}{}
                wg.Add(1)
                go func() {
                    defer func() { <-sem; wg.Done() }()
                    runOneRequest(scenario, cfg, &result, &mu)
                }()
            }
        }
        wg.Wait()
        return result
    }

    log.Fatal("either Requests or Duration must be set")
    return result
}
```

**Scenario registry with DAG dependencies.** Every scenario has a `Name`, an optional `Init()` that runs once before execution (for setup like registering a test user), a `Call(ctx)` that the runner invokes N times concurrently, and a `DependsOn []string` list of other scenarios that must run first. The registry topologically sorts scenarios through a recursive DFS with cycle avoidance via a `visited` set:

```go
// load-tests/units/scenario/registry.go
type Scenario struct {
    Name      string
    Init      func() error
    Call      func(ctx context.Context) error
    DependsOn []string
}

var registry map[string]*Scenario

func ResolveScenarioOrder(selected []string) ([]*Scenario, error) {
    visited := map[string]bool{}
    var result []*Scenario
    var visit func(name string) error

    visit = func(name string) error {
        if visited[name] {
            return nil
        }
        sc, ok := Get(name)
        if !ok {
            return fmt.Errorf("unknown scenario: %s", name)
        }
        for _, dep := range sc.DependsOn {
            if err := visit(dep); err != nil {
                return err
            }
        }
        visited[name] = true
        result = append(result, sc)
        return nil
    }

    for _, name := range selected {
        if err := visit(name); err != nil {
            return nil, err
        }
    }
    return result, nil
}
```

The payoff is that you can write a `users_auth_register` scenario whose `Init()` provisions a user, a `users_auth_login` scenario that `DependsOn: []string{"users_auth_register"}`, and so on up a chain of stateful prerequisites. You run `-scenarios=users_auth_login -concurrency=50 -duration=30s` and the framework automatically runs the registration first, then hammers login with fifty concurrent workers for thirty seconds. No setup scripts, no fixture files, no shell glue.

Scenarios are registered with the framework via the Go blank-import plugin pattern — the `samples/` package has an `init()` that calls `scenario.Register("key", &Scenario{...})`, and `main.go` imports it as `_ "github.com/.../samples"`. Adding a new scenario is one file and one import line.

**Three report formats.** After a run the framework writes one of `print` (formatted terminal table), `json` (structured for CI consumption), or `html` (a rendered page with latency histograms), to the `./reports/` directory.

### Why I Wrote More Tests Than Service Code

Counting by line count, the lobby service's integration test framework and the load-tests framework combined are substantially larger than the lobby service itself. That's not because I over-engineered the tests — it's because **the lobby's correctness is entirely about how it behaves under load**, and no amount of unit testing captures that. Bugs in matchmaking don't show up with two players. They show up with fifty players connecting simultaneously across four instances, where one instance's Redis hiccup causes a `redsync` retry that briefly lets two players race into the same slot of a full lobby. The only way to see those bugs is to reproduce them reliably, and the only way to reproduce them reliably is to have a test framework that can orchestrate dozens of concurrent gRPC clients against a real Redis Cluster and real NATS container, with a report that tells you exactly which scenario produced which failure.

The testing work is the reason the service is trustworthy. It is also the work I'm proudest of on this project.

---

## Protobuf & Code Generation

The `protobuf` repository is the single source of truth for every RPC contract in the system, managed with **`buf`** and generated **three ways** from one set of `.proto` files:

- **`buf.gen.go.yaml`** — Go server stubs and gRPC clients, consumed by every backend service in the monorepo.
- **`buf.gen.kt.yaml`** — Kotlin client bindings for the planned Android frontend, generated via `protoc-gen-grpc-kotlin` into the dedicated `kotlin-gen` repository. The planned Android client would have talked to the API gateway **directly over gRPC** using those bindings — no REST bridge, types end-to-end from the server to the mobile UI.
- **`buf.gen.doc.yaml`** — **Markdown API reference auto-generated from the same `.proto` sources** through a custom template in `protobuf/templates/api-template.tmpl`. The per-service API reference in the docs wiki is not hand-written — it is regenerated on every contract change, which is the only way to keep documentation honest in a project with this many moving parts.

Five service surfaces are defined across the proto tree: `users/v1/{auth, profile, admin, social, shared}`, `questions/v1/{client, admin, questions, shared}`, and `lobby/v1/lobby`. The last one uses **gRPC server streaming** for the `JoinLobby` RPC, which is what makes the distributed lobby architecture possible in the first place — one streaming call per player, held open for the life of the match.

---

## Documentation — the Team Handbook

I wrote the entire documentation wiki for QuizWars personally, for the team I was trying to build around the project. It lives in the `docs` repository as an **Obsidian vault** under `docs/QuizWars/`, with an internal link graph, a canvas file for the server diagram, and bilingual coverage (English and Russian) for the parts a non-English-speaking teammate needed. I filled the role of a tech lead on paper as much as in code — designing the architecture, writing the docs that explained it, and keeping the handbook up to date as decisions changed.

The vault is organized into:

| Section | Content |
|---|---|
| **`tech/`** | Architecture canvas, server table, per-service API references, gateway reference (ENG + RUS), gRPC contracts, clients, side servers. |
| **`game/`** | Game modes and rules. |
| **`deploy/`** | Server setup guides (ENG + RUS), staging environment walkthrough. |
| **`attachments/`** | Diagrams, screenshots, auxiliary assets. |

The top-level `Quiz Wars.md` is the entry point, with Obsidian's wiki-link syntax pointing to every sub-document. For a project that was supposed to onboard a distributed team, the documentation had to carry as much weight as the code — and in the end, it is one of the things I kept deliberately even after the team dissolved, because it is the clearest artifact of the architecture.

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Language** | Go 1.24 (monorepo via `go.work`) |
| **RPC** | gRPC, protobuf v1, server streaming |
| **Service Discovery** | Consul |
| **Hot State** | Redis Cluster (multi-master, multi-replica) with `redsync` distributed locks |
| **Pub/Sub** | NATS (per-lobby subject fan-out) |
| **Relational Storage** | PostgreSQL via custom `dbx` layer |
| **Config** | Viper with hot reload and per-section subscribers |
| **Logging** | Zap (structured, live-configurable) |
| **Tracing** | OpenTelemetry → Jaeger |
| **Metrics** | Prometheus (dedicated HTTP endpoint per service), `go-grpc-prometheus` interceptors |
| **gRPC middleware** | recovery, metrics, prometheus, OTel stats handler, custom auth and rate limit |
| **Client Generation** | `protoc-gen-go`, `protoc-gen-go-grpc`, `protoc-gen-grpc-kotlin` |
| **Admin UI** | Server-rendered Go templates with modular frontend assets |
| **Integration Testing** | `testcontainers-go` for real NATS + real Redis Cluster, custom HTML report generator with 7 Go templates |
| **Load Testing** | Custom bespoke gRPC framework — dual-mode runner, DAG scenario registry, print / JSON / HTML reports |
| **Planned Client** | Kotlin Android, gRPC over the generated `kotlin-gen` bindings |

---

## What I Learned

- **Designing for "single writer, many readers anywhere" is a specific discipline.** It is tempting to reach for a shared-state primitive (Raft, etcd, a consensus library) when you need cross-instance coordination. In QuizWars I learned that for a workload that is naturally partitioned by a key (every lobby is owned by one instance), the cheaper and more robust answer is *local in-process state for the owner + pub/sub fan-out for everyone else*. NATS did the entire job; I never needed a consensus system. The trick is recognizing which shape your problem actually has.
- **Testing is the service.** I went into the lobby service thinking I was building a matchmaking backend. I came out of it having built a matchmaking backend *and* two test frameworks, and the frameworks are what I trust. For any real-time system with meaningful concurrency, the ratio of test-infrastructure to business-logic is not 1:1, it is closer to 2:1 in the other direction, and that is correct.
- **`go-common` is the reason services stay cheap to build.** Every `main.go` in this repository is twenty lines long because the fourteen packages in `go-common/pkg/` do the heavy lifting: config, Consul registration, OTel wiring, Prometheus exposition, gRPC middleware, typed errors, testcontainer factories. Adding a sixth service to this monorepo is not a week of scaffolding — it is a day of writing the domain logic and plugging it into the same foundation everything else uses. That is the payoff of investing in a shared library early.

---

## Status

**Active development.** Core services — users, questions, lobby, admin panel, API gateway — are implemented and running, with the lobby service carrying the most sophisticated functionality and the bulk of the testing work. The shared foundation in `go-common` is stable and reused across every service. Both custom test frameworks (integration + load) are live and exercising the lobby service against real Redis Cluster and NATS containers today. The planned Kotlin Android client is outside the scope of this backend repository. Work continues on additional game modes, the admin panel's feature surface, and extending the load-test scenario library to cover the matchmaker under skewed player distributions.

---

*Built by [David Movsesian](https://github.com/davidmovas)*
