# Сдача проекта: минимум действий

## Вариант 1 — GitHub сам запускает эксперименты и собирает PDF

Скачай и распакуй архив в новую папку, открой в ней Terminal. В GitHub CLI (если установлен):

```bash
gh auth login --hostname github.com --git-protocol https --web --scopes workflow
gh auth setup-git
git init -b main
git add .
git commit -m "Implement Kafka and RabbitMQ comparison"
gh repo create go-broker-comparison --private --source=. --remote=origin --push
```

Если gh не установлен: `brew install gh` (при наличии Homebrew). На этапе авторизации выбери GitHub.com, HTTPS, вход через браузер. Если репозиторий с этим именем уже существует, не создавай второй и не делай force push: пришли его URL, чтобы выбрать безопасную команду.

Приватный репозиторий выбран, потому что титульник содержит личные данные. Если нужен публичный портфолио-репозиторий, отдельно убери личные данные из отчёта.

В репозитории открой вкладку Actions → Broker experiments and PDF. Дождись завершения. Внизу страницы прогона в Artifacts скачай broker-comparison-results.zip. В нём отчёт report/main.pdf, фактические CSV и логи. Если запуск красный, не сдавай ошибочные значения; пришли лог или архив артефакта.

## Вариант 2 — локально на Mac

Запусти Docker Desktop, затем:

```bash
make submit
```

Если XeLaTeX не установлен, отчёт обновится в виде исходников, а PDF нужно будет собрать в Overleaf (XeLaTeX) либо прислать results/ в чат. Для быстрого запуска: `make submit EXPERIMENT_ARGS=--quick`.

## Что сказать на защите

Kafka сохраняет записи после commit: новая группа независимо читает доступную историю. RabbitMQ в обычной очереди удаляет задачу после ACK. До подтверждения в обеих системах возможна повторная доставка. Сравниваем конкретную конфигурацию, а не теоретический максимум скорости.
