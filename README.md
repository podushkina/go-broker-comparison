# Kafka vs RabbitMQ — Go experimental stand

Сравнение Apache Kafka и RabbitMQ (обычные AMQP-очереди) на одинаковом потоке событий заказа. Цель — изучить модель хранения, повторное чтение, подтверждения и производительность при одинаковом синхронном профиле.

## Запуск

Требования: Go 1.23+, Python 3.8+, Docker Compose v2, make. Для локальной сборки PDF — XeLaTeX и latexmk (необязательно).

```bash
make submit
```

Укороченный вариант: `make submit EXPERIMENT_ARGS=--quick`. Для повторений: `make submit EXPERIMENT_ARGS=--repeat=3`.

GitHub Actions выполняет полный цикл на Linux при push в main. Вкладка **Actions → Broker experiments and PDF → Artifacts → broker-comparison-results** содержит PDF, CSV, исходники LaTeX и логи. Результаты появляются только после выполнения экспериментов.

## Архитектура

```mermaid
flowchart TD
  P[Producer Go] --> I[Publisher interface]
  I --> K[Kafka: topic / partition]
  I --> R[RabbitMQ: exchange / queue]
  K --> C[Receiver interface]
  R --> C
  C --> H[Consumer Go: validation, Handler, ACK / commit]
```

| Путь | Назначение |
| --- | --- |
| cmd/producer | Генерирует JSON-события, ожидает подтверждение отправки |
| cmd/consumer | Принимает и обрабатывает события, подтверждает доставку |
| internal/broker | Общие интерфейсы и адаптеры |
| internal/event, internal/consumer | Модель, валидация, бизнес-обработка, статистика |
| internal/observation | CSV-наблюдения |
| scripts/experiments.py | Запуск и расчёт метрик |
| scripts/report_results.py | Таблицы, графики и интерпретация измерений |
| report/main.tex | Отчёт LaTeX |

## Эксперименты

- Replay: 30 событий, повторное чтение после подтверждения (новая группа Kafka, обычная очередь RabbitMQ).
- Throughput: 1000 и 10000 событий, синхронная публикация без ограничения целевого темпа.
- Latency: целевые 100 и 500 сообщений/с, p50/p95/p99, фактический темп и сквозная пропускная способность.

Каждый прогон использует новый ресурс, 20 событий прогрева и одинаковый payload. Один брокер, один producer, один consumer, Kafka RF=1, одна партиция, acks=all; RabbitMQ durable queue, persistent, publisher confirms, prefetch=1. Это не тест предельной производительности и не проверка кластерного отказа.

## Данные

`results/summary.csv`, `results/replay.json`, `results/environment.json` и исходные файлы в `results/raw/`. Отчёт строится только по полученным результатам. При ошибке сценария журнал сохраняется, а запуск завершается с ненулевым кодом.

## Вручную

```bash
make up
make producer BROKER=kafka COUNT=1000
make consumer BROKER=kafka COUNT=1000
make producer BROKER=rabbitmq COUNT=1000
make consumer BROKER=rabbitmq COUNT=1000
make down
```

Для Kafka можно поменять GROUP при повторном чтении; для RabbitMQ обычная очередь после ACK не содержит завершённых задач. Обработчик должен быть идемпотентным в промышленной среде: подтверждение брокера не атомарно с внешним бизнес-эффектом.

Инструкция по публикации: [START_HERE.md](START_HERE.md).
