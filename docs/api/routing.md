# Routing API

## Implemented routers

### `DirectRouter`
Point-to-point routing to a single target actor. This is the simplest command-style router.

### `TopicPubSubRouter`
Topic-based publish/subscribe routing with explicit subscription management. It mirrors the actor system's built-in pub/sub surface but is reusable as an independent routing object.

### `BroadcastRouter`
Fan-out delivery to all configured targets. Supports excluding specific targets at route time.

### `ContentBasedRouter`
Routes a message by evaluating ordered rules against a `MessageEnvelope`. Supports optional deduplication of repeated targets.

### `ConsistentHashRouter`
Routes related messages to the same actor based on a routing key and a consistent hash ring.

### `WorkflowRouter`
Routes from a named workflow source step to one or more actor targets based on workflow-state predicates.

## Route result types

Most routers return a small result object so callers can inspect what happened:
- `DirectRouteResult`
- `TopicPublishResult`
- `BroadcastRouteResult`
- `ContentRouteResult`
- `ConsistentHashRouteResult`
- `WorkflowRouteResult`

## Design notes

The routing layer is intentionally separate from workflow orchestration and from the actor runtime. That keeps routing as a pluggable policy:
- workflows can use routers
- actors can use routers
- routers can evolve independently of scheduling and mailbox concerns
- route decisions can be tested without booting a whole distributed stack
