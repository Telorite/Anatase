# Prod-ready gap #12+#14 (PostgreSQL) — staging-отчёт

Статус: **не prod-ready полностью**. P0 #1/#5/#6/#7 частично закрыты кодом и тестами в этой ветке; #2/#3/#4 и E2E-нагрузочные проверки #9 — BLOCKED (нужны операторские процедуры, копии обеих боевых БД и staging-окружение; production не менялся, использовались только синтетические disposable БД).

## База и интеграция

- База: `027a0c72199c88de69b3994b8c1cc21e3dc2996a` (PR #14 `fix/operator-environment-guards`), ровно один коммит поверх `ab5f9446683c78ea7b247cd7f82f179894bfe89d` (PR #12, `feat/scoped-engine-and-turso`). Оба PR на момент работы: OPEN, required CI зелёный (unit/features/postgres/fuzz/embedded-turso/rust — pass).
- Параллельная работа («шестой батч», ханты A+B+C) лежала незакоммиченной поверх `ab5f9446` в `anatase-audit/head3`: на ноутбуке 47 файлов (+853/−128), на `ssh pc` — та же база плюс 2 файла, изменённые уже после переноса на ПК 2026-12-15 10:06–10:11 (`tests/support/quality/moderation.rs` — clippy collapsible fix; `tests/support/decision_shadow.rs` — `is_present=true` в фикстуре admin-снапшота; без неё `postgres_migrations` падал 9/10). Локальный патч оказался точным префиксом PC-патча; PC-only правок в Anatase ровно эти два файла.
- Интеграция: ветка `integration/pr14-plus-sixth` от `027a0c72`; шестой батч слит поверх. Пересечения PR14×шестой = 26 файлов: 15 идентичны, в 8 взят суперсет шестого, в `src/app.rs` и `src/bin/dev_bot_smoke_send.rs` оставлен PR14 (строже: `var_os(ENV_FILE)`, парсинг аргументов до загрузки `.env.dev`), в `src/config.rs` — реализация шестого, усиленная до `!is_finite || partial_cmp != Greater` (шестой вариант пропускал `+inf`, PR14-тест это ловит) плюс сохранён тест PR14.
- Turso/FSM не трогались (экспериментальные).

## Инвентарь «доп. правок» локально и на `pc`

| Дерево | Локально (new-laptop) | На `pc` (ssh, `~/Projects/opencode-pereezd.lwgPa3sB/work/`) | Вывод |
|---|---|---|---|
| Anatase `head3` (ab5f9446) | HEAD `ab5f944`, dirty 47 файлов | HEAD `ab5f944`, dirty 49 файлов = локальные + 2 тестовых файла (см. выше) | PC-правки интегрированы этой веткой |
| `teloxide-audit-wt` | HEAD `4942e0f7` (= remote), dirty `dispatcher.rs` с маркером `MUTANT-WATCH respawn skipped`, untracked `scripts/audit_inventory.py` (sha256 `e04884d6…`) | HEAD `17e1bd7b` — 5 незапушенных коммитов поверх (`4d586408` B5-D02 watch, `fa0f91a3` Redis Lua >2^53, `494ddb81` webhooks H16/H17, `119ebb29`, `17e1bd7b` downstream Anatase contract) | **Локальный dirty — мутант/промежуточное состояние; не коммитить.** PC-коммиты пушить отдельным решением (это другой репозиторий, не Anatase) |
| `teloxide-fork` (`fix/audit-hardening-dec13`) | dirty 48 файлов | dirty 49 файлов | Ни одна сторона не суперсет. Брать: с PC — `crates/teloxide-core/src/bot/api.rs` (+`payloads/codegen.rs`, `tests/bot_api_10_4_integration.rs`), с ноутбука — `dispatching/dispatcher.rs`+`utils/shutdown_token.rs`, `dispatching/handler_description.rs`; `webhooks/axum.rs`, `teloxide-statistics/src/storage.rs` — паритет/формат. Мутантов нет |
| `anatase-audit/{head,head2,base}`, `tba-fix4` | clean (base/head2 в /tmp-worktree) | clean | — |

## Что сделано в этой ветке (сверх слияния)

1. **Feature-gate блокер (P0 #6).** `probe_ask_route` и `llm_profile_smoke` звали `config.ask_agent_route()` (`#[cfg(feature="ask")]`) без гейта: `--no-default-features` падал. Добавлены `[[bin]] required-features=["ask"]` и `["moderation","ask"]` соответственно. Регрессия введена шестым батчем, в чистом PR14 её не было.
2. **Ограничение ожидания migration lock (P0 #1).** `acquire_migration_lock`: wall-clock дедлайн `MIGRATION_LOCK_TIMEOUT_MS` (по умолчанию 120 c, parse fail-fast, trim), warn после 5 c, bail по истечении. Раньше — бесконечный poll.
3. **Read-only preflight журналов (P0 #1).** `db::check_migration_journals`/`verify_migration_journals` (только SELECT): обе `_sqlx_migrations` и `_anatase_poll_migrations` — версии/checksum/success против встроенных миграторов, compat-цепочка при `20261213121500`, legacy allowlist `20260927120000` (только main), `indisvalid && indisready` для `telegram_poll_identity`. Операторский режим: `migrate --check` (exit 1 при дрейфе, без DDL/ACL). Покрыто ignored PG-тестами на scratch-БД (fresh → pending; tamper checksum; bogus version; failed poll row; allowlisted версия не флагается).
4. **Маскировка ошибок записи в updates (P0 #5, частично).** `handle_message_reaction`, `handle_message_reaction_count`, `handle_chat_member_scoped`: раньше ошибка записи логировалась и возвращался `Ok`. Теперь ретраи 3× (100/200 мс, `engine::diagnose`) → `Err(RequestError::Io)`; для chat-member greeting-эффект не запускается без durable-записи. Юнит-регрессии на мёртвом пуле + негативный контроль (unmanaged chat → `Ok` до БД).
5. **Атомарность `save_chat_member_event` (P0 #5).** Событие+snapshot+chat_user+confirmed-membership в одной транзакции (раньше ретрай после частичного фейла дублировал события: у таблицы нет unique key). Профильные upsert'ы остались вне (идемпотентны, своя tx). Остаток: неоднозначный commit (потерян ответ после коммита) при ретрае по-прежнему может продублировать событие — нужен unique key отдельной миграцией.
6. **Ingest команд (P0 #5).** `handle_command_scoped`: ошибка `ingest_message` больше не маскируется `Ok`; ретрай 3× → `Err`. Трассировка показала: все достижимые эффекты ingest конфликт-фестированы — ретрай безопасен. Ping-bypass при недоступной БД сохранён.
7. **Undo revalidation при claim→processing (P1 #8).** `start_undo_operation` под `lock_target` перепроверяет: expiry, статус по виду операции (`undo`→applied, `restore`→revoked), latest-active (для undo) / отсутствие активного ограничения (для restore), владение батчем актором операции; при отказе операция завершается `failed` + событие `undo_skipped`, при expiry акция → `expired`. Раньше CAS без ревалидации пропускал просроченные/вытесненные действия к Telegram-эффекту. PG-тест: expiry/superseded/latest-мутация/double-start/restore-expiry. Мутант-контроль: на исходном коде новый тест падает.
9. **Регрессия шестого батча в profile-refresh intents (найдена CI).** Первый CI-прогон PR упал на ignored enrichment-тестах: deferral материализации аудита при непроведённом refresh'е профиля хоронил интенты одноразовых пользователей (reconciler не умеет запускать refresh, попытки сгорали до `failed_at`). Deferral откачен (option A по ревью), follow-up B (reconciler ставит refresh-jobs в очередь и не сжигает попытки на deferral'ах) — отдельная задача. На `ab5f9446` оба теста зелёные, на шестом батче падали детерминированно.
10. **Групповой `/qr` (P0 #7).** Аудит подтвердил: `/qr` в группах форсится в ephemeral, нет получателя → подавлен, публичного фолбэка нет, payload не пишется в архив/логи, MCP журнал QR-таблиц не экспонирует. Доказательства живой ephemeral-доставки (`ephemeral_message_id` не проверяется) нет — см. BLOCKED.

## Команды и результаты (локально, синтетические БД)

Окружение: podman `pgvector/pgvector:0.8.2-pg16-bookworm` на `127.0.0.1:5433`, БД `tg_ai_bot_test(_b)` по `scripts/dev_db.sh reset-test`, миграции через `cargo run --bin migrate`. Production credentials/данные не использовались.

| Проверка | Результат |
|---|---|
| `cargo fmt --all -- --check` | PASS |
| `cargo clippy --workspace --all-targets -- -D warnings` | PASS |
| `cargo test --workspace --all-targets` | 1003 passed / 0 failed / 88 ignored (46 suites) |
| `cargo check --no-default-features --workspace --all-targets` | PASS (до фикса №1 падал на `probe_ask_route`) |
| ignored PG: `postgres_migrations` (10) | PASS 10/10 |
| ignored PG: `manual_moderation` (8, incl. новый undo-тест) | PASS 8/8 |
| ignored PG: `db::tests` journal+lock (2) | PASS |
| ignored PG: `chat_db_mcp ingress` (tx-путь chat-member) | PASS |
| `migrate --check`: мигрированная БД | PASS exit 0 |
| `migrate --check`: свежая БД | FAIL exit 1 (все pending — корректно) |
| `migrate --check`: tamper (checksum/bogus/failed poll) | FAIL exit 1, все три дрейфа в отчёте, allowlisted `20260927120000` не флагается |
| `./scripts/test.sh` целиком (reset БД, обе БД, workspace, все ignored PG/MCP singles) | PASS exit 0 |
| Мутант: undo-тест на исходном `start_undo_operation` | FAIL как ожидается (тест ловит дефект) |

Ревью: каждый важный шаг проверялся независимым субагентом (слияние, feature-gate фикс ×2, pc-инвентарь, миграции/preflight аудит, updates/qr/undo аудит, undo-фикс, preflight+tx+ingest фиксы, финальный diff). Блокеров на финальной ревизии нет.

## RTO/RPO и rollback (замеры на синтетике)

- Чистая миграция пустой БД текущим HEAD: **7.5 c** wall (warm бинарь).
- Upgrade `120f3cc` → текущий HEAD на той же БД: **0.3 c** (инкрементальные миграции).
- **Rollback на `120f3cc` после upgrade НЕ работает из коробки:** его `migrate` отказывает с `applied SQLx migrations are missing from the embedded source: [20261213170000]`. Совместимого готового rollback-SHA для текущей схемы нет.
- `20261213170000_voice_failure_count` аддитивна (колонка с default + backfill). Операторская процедура отката на `120f3cc`-бинарь: удалить строку журнала `20261213170000` после проверки аддитивности (лишняя колонка старому бинарю не вредит) **или** восстанавливать БД из бэкапа, сделанного до upgrade.
- RPO при restore-from-backup = интервал бэкапа; потери записей, сделанных кандидатом после upgrade, этим путём не восстанавливаются (требуется reconciliation-шаг, его нет — см. BLOCKED). RPO/RTO на копиях боевых БД не измерялись: копий нет и доступы запрещены условием задачи.

### Двух-БД репетиция на синтетике (`scripts/two_db_rehearsal.py`)

Полный цикл на двух disposable БД (`rehearsal_a`, `rehearsal_b`, разные синтетические данные; prev-бинарь собран на `120f3cc`, current — на HEAD ветки; полные результаты: `docs/two-db-rehearsal-results.json`):

| Фаза (обе БД) | rehearsal_a | rehearsal_b |
|---|---|---|
| `prev_migrate_empty` (пустая БД @120f3cc) | 6.73 c | 2.98 c |
| upgrade → HEAD | 0.12 c | 0.13 c |
| rollback-процедура целиком (delete journal row + prev migrate + snapshot/insert) | 1.56 c | 1.59 c |
| re-upgrade → candidate | 0.04 c | 0.05 c |
| `pg_dump -Fc` размер / время | 352593 B / 0.23 c | 352587 B / 0.23 c |
| размер БД before → final | 13 253 655 → 13 392 919 B | 13 278 231 → 13 368 343 B |

Сверено на каждой фазе: строки профилей/сообщений/voice-jobs/intents (pre-upgrade, post-upgrade и rollback-era записи все на месте, вычисленный `rows_lost=0`), содержимое (first_name/text профилей и сообщений), оба журнала (main 133→134, poll 0→4 — у `120f3cc` отдельного poll-мигратора ещё нет), poll-фикстура (parent + `poll_option_added` service message: на upgrade история материализует `telegram_poll_option_events` и снапшот родителя с сохранением `poll_previous_text`; переживает rollback и re-upgrade), invalid indexes = 0, poll index valid+ready, число грантов `nedobot_mcp_ro` постоянно (28, ассертится) и poll-MCP-вьюхи существуют. Единственная мутация rollback-процедуры: при re-upgrade аддитивная миграция перезаписывает `failure_count := attempts` для in-flight voice-jobs — упражнены pending/retry_wait (переписываются) и sent/delivery_unknown/failed (не тронуты), остальные in-flight статусы идут тем же предикатом; репетиция ассертит каждое превращение поименно. RPO journal-процедуры на синтетике = **0 строк** (значения `failure_count` in-flight строк при этом переписываются — это не потеря строк); RTO rollback-процедуры ≈ **1.6 c** (пустая синтетика, не боевые объёмы; prev_migrate второй БД быстрее из-за прогретого кэша). Restore-путь не упражнялся: его RPO = интервал бэкапа, место = размер дампа выше масштабируется от объёма. Артефакт (`docs/two-db-rehearsal-results.json`) самодостаточен: полные SHA prev/current, профиль бинарей (debug), PG-версия и цель.

## Статус по пунктам цели

| # | Пункт | Статус |
|---|---|---|
| 1 | Read-only preflight обоих журналов, checksum/success, legacy allowlist, `indisvalid/indisready`, bounded lock | **Частично.** Код+тесты есть (`migrate --check`, `verify_migration_journals`, bounded lock). Добавлено: verify-only startup главного сервиса (`ANATASE_STARTUP_MIGRATION_MODE=verify`, default прежний `migrate`), привязка `ANATASE_EXPECTED_DATABASE_NAME` против `current_database()` в старте, `migrate --check` и apply-пути, отражение режима в `validate_instance_config`. Release rollout теперь выставляет verify-mode обоим инстансам сам (`set_startup_verify_mode.sh` после установки, до рестартов; откат восстанавливает предыдущий `.env`), а GRANT из deploy убран — только read-only precheck наличия операторского гранта. Не закрыто: default без env прежний mutating `migrate()` (dev/fresh установки), bundle по-прежнему поставляет migrator-capable хелперы (они вызывают `migrate()`, но под expected-DB гардом) |
| 2 | Immutable SHA + успешный required CI, manifest/hash bundle, locked deps, ABI всех бинарников, один артефакт staging→prod | **Частично.** Добавлено: release workflow fail-closed требует `unit/features/postgres/fuzz/embedded-turso` = success именно на собираемом SHA (скрипт гейта — из коммита запуска workflow, не из кандидатного дерева; ночной job переименован в `embedded-turso-nightly`, чтобы не коллидировал по имени), glibc≤2.39 + OpenSSL проверка по всем 18 бинарям из installer-списка, `BUILD_INFO.txt` включён в `SHA256SUMS` и содержит `cargo_lock_sha256` (хэш датируется собираемым деревом при `--locked`). Остаётся BLOCKED: staging-окружения/промоушна артефакта нет (один и тот же артефакт качается deploy-джобой из build-джобы того же запуска) |
| 3 | Транзакционная выкладка: единый lock, durable journal, mixed generations, fault tests (partial/disk-full/SIGTERM/failed restart), rollback-контракт .env/TOML/ACL | **Частично.** Добавлено: rollout-wide flock в remote-скрипте release workflow (preflight/install/restart/health/rollback под одним локом, инсталлер пропускает свой при `NEDOBOT_RELEASE_LOCK_HELD=1`), durable append-only journal installer+workflow (фазы, per-binary swaps, exit status; переживает partial-backup cleanup), TERM/INT-ловушки, restore сохраняет отличающиеся текущие `.env` и TOML в `<file>.pre-rollback.<ts>` и восстанавливает TOML (раньше не восстанавливался), fault-тесты: ENOSPC (stub `cp`), SIGTERM на staging (stub `ln`), journal/preserve. Generation-atomic установка: каждое поколение собирается целиком в `generations/<id>`, видимый набор переключается одним rename симлинки `target/release` (pre-generation legacy-раскладка конвертируется с захватом текущих файлов, restore тоже собирает поколение из бэкапа и флипает), журнал фиксирует built/switched/pruned, fault-тест на сбой самого switch (`mv`-stub) доказывает, что старое поколение остаётся живым. Не закрыто: failed-restart как fault-инъекция (нужен systemd; rollback rests на health gates workflow), окно конвертации legacy→symlink между `mv` старой директории и созданием симлинки (под rollout-локом, сервисы в этот момент не рестартуются). GRANT больше не выдаётся бандлом: deploy только проверяет read-only наличие операторского гранта до рестарта MCP, поэтому откатывать нечего |
| 4 | Копии обеих БД: upgrade→candidate→rollback→candidate, `120f3cc`, сверка данных/ролей/очередей, RTO/RPO | **Частично (синтетика пройдена полностью).** `scripts/two_db_rehearsal.py` на двух disposable БД: prev `120f3cc` → synthetic rows → upgrade HEAD → post-upgrade rows → rollback-процедура (delete journal row аддитивной миграции) → rollback-era row → re-upgrade → `migrate --check` зелёный; reconciliation по данным/журналам/индексам/грантам/очередям, RTO/RPO/размеры замерены (см. выше и `docs/two-db-rehearsal-results.json`). Остаётся BLOCKED: это синтетические БД, а не обезличенные копии боевых (доступы запрещены условием); restore-путь из бэкапа не упражнялся, его RPO не замерен; объёмы времени/размера — пустая схема, не боевые данные |
| 5 | Границы подтверждения Telegram updates | **Частично.** Убрана маскировка в reaction/reaction_count/membership + command ingest, chat-member транзакционен, ретраи до `Err`. Структурно не решено: offset в форке телoксида двигается при yield, `Err` хендлера ≠ nack/redelivery; durable ingress для message/reaction/member нет; дедупликация только местами (reaction — unique index; chat-member events — нет unique key; reaction_count без event_at fence). Это отдельный проект (durable inbox), не правка этой ветки |
| 6 | Унификация startup/validator/operator config, ENV_FILE, sandbox от prod credentials | **Частично.** PR14+шестой батч унифицируют `load_env_file`/`ENV_FILE` и гейтят операторские бинари; smoke-цели требуют явного `--chat-id`. Не унифицировано: precedence `ENV_FILE` vs `.env` в разных бинарях местами расходятся (`dev_bot_smoke_send` грузит `.env.dev`), instance/bot/DB binding не валидируется против ожидаемой БД |
| 7 | Групповой `/qr` выключен без приватного канала | **Подтверждено аудитом кода** (ephemeral-only, suppress без получателя, без публичного фолбэка). Живой доставки не доказано: `ephemeral_message_id` не проверяется — до доказательства считать функцию включённой только в ephemeral-режиме, как сейчас |
| 8 | Undo revalidation | **Закрыто кодом+PG-тестом** (см. выше). Остаток inherent: expiry между start-commit и Telegram-эффектом не закрывается без удержания лока через сетевой вызов; exactly-once внешнего API не обещается |
| 9 | E2E обоих ботов и MCP, метрики, пороги в gate | **Частично (mock-гейт зелёный).** `scripts/e2e_mock_gate.py` в `scripts/test.sh`: настоящий бинарь против mock Bot API + disposable PG, verify-mode startup. Замерено и гейтится численно: readiness 0.2 c (≤30), ingest lag max 0.2–2.9 c по прогонам (≤10), 429 recovery, graceful SIGTERM drain exit 0 (найден и починен дефект: teloxide ctrlc ловил только SIGINT — добавлен SIGTERM-обработчик в `app.rs` с петлёй на Idle), restart readiness от baseline, resume без дублей (8/8), oldest pending intent age при ненулевых интентах (прекондишн >0), pending voice jobs, error-lines вне окон 429/outage = 0 (гейтится). Полный `scripts/test.sh` с этим гейтом — PASS локально; в CI гейт подключён отдельным шагом postgres-джоба. Результаты: `docs/e2e-mock-results.json`. Не покрыто: второй инстанс/MCP-транспорт в этом гейте (существующие ignored MCP-тесты зелёны отдельно), backlog-drain под нагрузкой, queue saturation, частичная доставка внешних эффектов, DB-outage в гейт не входит (измеряется, не гейтится — см. #5) |

## Что нужно для снятия BLOCKED (операторские шаги, вне кода этой ветки)

1. Release: гейт `workflow_dispatch` — требовать успешные required check-runs именно на собираемом SHA; ABI-проверка всех бинарей из установочного списка; `BUILD_INFO.txt` и хэш `Cargo.lock` в `SHA256SUMS`; staging-job на том же артефакте.
2. Rollout: единый host-lock на preflight→install→restart→health→rollback, durable journal с resume после SIGKILL, тест ENOSPC/SIGTERM/failed-restart, merge-aware restore `.env` (не затирать операторские правки), определённая судьба TOML и GRANT при откате, GRANT вынести из bundle в отдельную операторскую процедуру.
3. Verify-only startup: перевести `app.rs` на `verify_migration_journals` после того, как оба инстанса стабильно мигрируются оператором до старта; до тех пор mutating startup — сознательный BLOCKED, а не PASS.
4. Репетиция на обезличенных копиях обеих боевых БД (синтетическая версия пройдена полностью, см. выше): тот же цикл плюс restore-путь из бэкапа с замером RPO на боевых объёмах и местом под бэкап/дамп.
5. Durable ingress для Telegram updates (inbox + дедуп по `(bot_id, update_id)` + nack-семантика), либо задокументированный и алертируемый ограниченный контракт потерь.
6. E2E с mock Bot API: polling readiness, backlog/drain, 409/429, частичная доставка; численные пороги lag/oldest/errors/retries/restart/drain в CI gate.
