# Цикл 02: Reliable jobs. Докази

Прогін 2026-12-08: `npm test`, 27 тестів, 27 pass, 0 fail.
Критерії завершення робочі: офіційного DoD для циклу немає.

## 1. Гарантії та докази

| Гарантія                                                          | Тест                                                                                 | Межа доказу                                                       |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------ | ----------------------------------------------------------------- |
| Збій запису outbox відкочує confirm                               | `An outbox insert failure rolls back confirmation`                                   | Збій імітовано через `CHECK (false)`, а не падінням процесу чи БД |
| Повторний confirm не створює нової події                          | `Confirming an order twice only increments the version once`                         | Послідовні виклики сервісу                                        |
| Конкурентні confirm створюють одну подію                          | `20 concurrent confirmations create exactly one outbox event`                        | 20 викликів в одному процесі                                      |
| Відмова publisher до прийняття лишає подію pending                | `Rejection before acceptance leaves the event pending for the next pass`             | In-memory publisher, не Redis                                     |
| Після втрати підтвердження relay доставляє той самий `event.id`   | `A lost acknowledgement causes a new relay to deliver the same event ID again`       | In-memory publisher, не Redis                                     |
| Повторна доставка не змінює inbox і документ                      | `Relay redelivery after a lost acknowledgement preserves one document and inbox row` | Handler викликається напряму, без черги                           |
| Конкурентні доставки дають один документ                          | `20 concurrent deliveries complete and create exactly one document`                  | Прямі виклики handler, не 20 worker                               |
| Дві різні jobs з одним `event.id` дають один документ             | `Two different queue jobs with one event ID produce only one document`               | Один worker                                                       |
| Збій запису документа відкочує inbox, повтор успішний             | `A document insert failure rolls back the inbox and allows delivery to retry`        | Збій імітовано через `CHECK (false)`                              |
| Тимчасова помилка повторюється                                    | `BullMQ retries a temporary processor failure and creates one document`              | Помилка до виклику handler                                        |
| Після 3 спроб job лишається `failed`, replay завершує ту саму job | `An exhausted job stays failed until replay completes the same job`                  | Replay викликається як функція з тесту                            |
| `SIGKILL` після коміту ефекту не дає другого документа            | `A stalled job is recovered after SIGKILL without creating a second document`        | Один kill в одній точці                                           |
| Окремі API, relay і worker доставляють замовлення                 | `Separate API, relay, and worker processes deliver a confirmed order`                | По одному процесу, локальні контейнери                            |
| Trace пов'язує три процеси й локалізує затримку старту worker     | `The trace shows that a delayed worker start, not the handler, caused the latency`   | Ін'єктовано лише затримку старту worker                           |

## 2. Що НЕ перевірено

- Кілька relay одночасно. `SELECT` не робить claim.
- Аварія, перезапуск або втрата даних Redis.
- Недоступність PostgreSQL під час роботи relay чи worker, відновлення циклу relay після помилок.
- Падіння relay як OS-процесу.
- Падіння worker до коміту ефекту як OS-процесу.
- Повторні stalled понад ліміт `maxStalledCount`.
- Concurrency worker > 1, кілька worker, навантаження.
- Завершення за `SIGTERM`/`SIGINT` під час активної job або проходу relay.
- Trace при помилках, retry, stalled і replay.
- Діагностика ін'єктованої затримки relay або handler.
- Різні хости й розбіжність годинників.
- Метрики та алерти (їх немає).
- Production-деплой.
- Інші major-версії BullMQ (у `package.json` `^5.81.6`).

## Відомі обмеження (випливають з коду, тестами не відтворені)

- Подія, публікація якої постійно падає, зупиняє прохід relay і блокує новіші події.
- Якщо Redis втратить job після запису `published_at`, relay її повторно не опублікує.
- Retention немає: outbox та inbox ростуть, completed і failed jobs не видаляються.
- Окремої операторської команди для replay у `package.json` немає.

## 3. Діагностика затримки

| Великий інтервал                                           | Етап               | Куди дивитися                                 | Перевірено ін'єкцією  |
| ---------------------------------------------------------- | ------------------ | --------------------------------------------- | --------------------- |
| `published_at - created_at`                                | До enqueue         | Чи працює relay, пауза між проходами, помилки | Ні                    |
| `processedOn - timestamp`                                  | Очікування в черзі | Чи є worker, чи зайнятий, зв'язок з Redis     | Так, вимкнений worker |
| `finishedOn - processedOn` і span `orders.document.handle` | Обробка            | SQL-запити, блокування                        | Ні                    |

Інтервали є наближеними межами: `created_at` це час початку транзакції, а `published_at` записується після `queue.add()`. Інтервал показує етап, а не першопричину.

Приклад із trace-тесту:

```json
{
  "traceId": "60b937f07afb320b563bca9815bc8672",
  "eventId": "c4359010-02b8-4ae7-b417-54324fbefc35",
  "ms": {
    "workerHold": 1500,
    "queueWait": 1691,
    "jobRun": 10,
    "handlerSpan": 7.66,
    "queueAddToWorkerSpan": 1691.43
  }
}
```

## 4. Відтворення

`npm test` (потрібен Docker для Testcontainers).
Ручний запуск API, worker і relay: [README](../../README.md).
