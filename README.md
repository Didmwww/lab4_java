# Лабораторна робота №4: Високопродуктивні сервіси на віртуальних потоках (Virtual Threads & Performance Benchmarking)

**Виконав:** Осадчий Дмитро Олександрович, група ІА-42
**Варіант:** V=1
* Тема варіанта: **Симулятор телеметрії та опитувач IoT-пристроїв (`NetworkTelemetryAggregator`)**

## Опис проєкту
Проєкт реалізує високонавантажений I/O-bound сервіс агрегації телеметрії IoT-пристроїв у пакеті `ua.kpi.comsys.vthreads` із трьома незалежними моделями конкурентності та навантажувальним бенчмаркінгом на 10 000 запитів:
* **Моделі даних та API:** незмінні записи `SensorQuery`, `SensorPing`, `TelemetryReport` та інтерфейс `NetworkTelemetryAggregator`.
* **Валідація та симуляція I/O (`ReplicaTelemetryClient`):** перевірка `deviceId` за шаблоном `DEV-[A-Z0-9]{4,8}`, перевірка типу метрики (`TEMPERATURE`, `HUMIDITY`, `PRESSURE`, `VOLTAGE`), опитування 3 резервних реплік (`Replica-A`, `Replica-B`, `Replica-C`) із затримкою 100–600 мс та негайне скасування решти запитів після отримання першого відгуку.
* **Три реалізації конкурентності:**
  1. `ThreadPoolTelemetryAggregator` — фіксований пул платформних потоків (`Executors.newFixedThreadPool`).
  2. `CompletableFutureTelemetryAggregator` — неблокуюча композиція через `CompletableFuture.supplyAsync` та `CompletableFuture.anyOf`.
  3. `VirtualThreadTelemetryAggregator` — легковагові віртуальні потоки через `Executors.newVirtualThreadPerTaskExecutor()`.
* **Бенчмаркінг (`PerformanceBenchmarkMain`):** фаза розігріву на 1 000 запитів, вимірювання на 10 000 паралельних запитів із розрахунком загального часу, пропускної здатності (ops/sec), перцентилів затримок (`p50`, `p95`, `p99`), пікової кількості потоків ОС (`ThreadMXBean`) та використання пам'яті Heap.

## Інструкція із запуску тестів та бенчмарку
Для запуску модульних тестів JUnit 5 виконайте в терміналі з кореня проєкту:

```bash
./gradlew test