BROKER ?= kafka
COUNT ?= 1000
TOPIC ?= orders
QUEUE ?= orders
GROUP ?= orders-consumer
RUN_ID ?=
ARGS ?=

.PHONY: up down logs producer consumer build test check

up:
	docker compose up -d --wait --wait-timeout 180
	docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic $(TOPIC) --partitions 1 --replication-factor 1

down:
	docker compose down

logs:
	docker compose logs -f

producer:
	go run ./cmd/producer --broker=$(BROKER) --count=$(COUNT) --topic=$(TOPIC) --queue=$(QUEUE) --run-id="$(RUN_ID)" $(ARGS)

consumer:
	go run ./cmd/consumer --broker=$(BROKER) --count=$(COUNT) --topic=$(TOPIC) --queue=$(QUEUE) --group=$(GROUP) $(ARGS)

build:
	go build -buildvcs=false -o bin/producer ./cmd/producer
	go build -buildvcs=false -o bin/consumer ./cmd/consumer

test:
	go test ./...

check:
	go mod tidy
	go fmt ./...
	go test ./...
	go vet ./...
	docker compose config --quiet

.PHONY: experiments
experiments: build
	python3 scripts/experiments.py $(EXPERIMENT_ARGS)

