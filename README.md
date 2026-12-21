# Kafka vs RabbitMQ

Experimental comparison of Apache Kafka and RabbitMQ using Go.

## Architecture

The project consists of two services:
- Producer — generates order events.
- Consumer — processes events and acknowledges messages.

Both services support Kafka and RabbitMQ through a shared broker interface.

## Usage

Requirements: Go, Docker Compose, Python 3.

Run the experiments:

    make experiments

Run unit tests:

    make test

## Benchmark results

Kafka 3.9.1 and RabbitMQ 4.1.4.
Single producer and consumer, synchronous publishing,
one partition or queue, messages approximately 1 KB.

### Throughput (messages/sec)

| Messages | Kafka | RabbitMQ |
|---:|---:|---:|
| 1,000 | 640.75 | 910.98 |
| 10,000 | 1028.10 | 874.69 |

### Latency (p95, ms)

| Target rate | Kafka | RabbitMQ |
|---:|---:|---:|
| 100 msg/s | 1.308 | 1.177 |
| 500 msg/s | 5.793 | 1.123 |

### Replay

Kafka: 30 of 30 messages were read again by a new consumer group.
RabbitMQ: no acknowledged messages remained in the queue.

All 28,060 measured messages were processed without
detected duplicates or missing messages.

## Conclusion

Kafka is suitable for retained event streams and independent
consumer groups. RabbitMQ is suitable for task queues and
flexible message routing.

Performance depends on workload and broker configuration.
These measurements do not represent maximum broker throughput.

[Experiment run and raw results](https://github.com/podushkina/go-broker-comparison/actions/runs/50696129434)
