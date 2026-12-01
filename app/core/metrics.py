from prometheus_client import Counter, Gauge, Histogram

# Define Prometheus metrics
WEBHOOK_DELIVERIES_TOTAL = Counter(
    'webhook_deliveries_total',
    'Total webhook delivery attempts by outcome',
    labelnames=["status"] 
)

WEBHOOK_DLQ_TOTAL = Counter(
    'webhook_dlq_total',
    'Total webhooks sent to the dead letter queue',
    labelnames=["reason"]
)

WORKER_IN_FLIGHT_REQUESTS = Gauge(
    'worker_in_flight_requests',
    'Current number of active HTTP delivery requests'
)

WORKER_RESULTS_QUEUE_DEPTH = Gauge(
    'worker_results_queue_depth',
    'Number of completed results waiting in the batcher'
)

WORKER_OPEN_CIRCUIT_BREAKERS = Gauge(
    'worker_open_circuit_breakers',
    'Number of endpoints currently blocked by the local circuit breaker'
)

WEBHOOK_DELIVERY_DURATION_SECONDS = Histogram(
    "webhook_delivery_duration_seconds",
    "Time spent executing HTTP webhook delivery requests",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

REDIS_STREAM_LENGTH = Gauge(
    "redis_stream_length",
    "Current number of messages in Redis Streams",
    labelnames=["stream"],
)

REDIS_DEFERRED_ZSET_SIZE = Gauge(
    "redis_deferred_zset_size",
    "Current number of webhooks parked in the deferred ZSET",
)

REDIS_CONSUMER_GROUP_PENDING = Gauge(
    "redis_consumer_group_pending",
    "Number of pending unacknowledged messages in Redis Stream consumer groups",
    labelnames=["stream", "group"],
)