# Антиспам v2: локальные признаки и Gemini Decision shadow

`gemini-decision-2` (миграция с `gemini-decision-1`, декабрь 2026; калибровка
вероятностей изменилась — policy bump до `decision-score-v6`) — закрытый
классификатор Decisions API, а не генеративная
Gemma. Native transport отправляет `POST /v1beta/decisions` с
`x-goog-api-key`. `/ask`, генерация и ASR продолжают пользоваться своими routes.
Спецификация протокола: https://aistudio.google.com/docs/decisions-api.

## Границы rollout

По умолчанию Decision работает в shadow. Режим `score_captcha` и его общая
метрика описаны в [Decision scoring](DECISION_SCORING.md); он явно включается
отдельно и разрешает только ephemeral captcha, а не прямой бан по модели.
Его очередь и `DecisionAssessment` отделены
от `new_user_audit_jobs`; результаты не конвертируются в legacy assessment,
в shadow не создают `auto_ban_evidence`, review, captcha, spam labels или Telegram actions.
Старый аудит и его generation/materialization fences сохраняются.
Новый `fresh_work_dm_funnel` — только review, включая разреженные/обфусцированные
предложения работы без суммы. Глобальный `min_text_chars=32` не снижен.
Для обфусцированного work/contact сочетания есть узкое исключение из shortcut.
Новое слабое правило и это исключение сохраняются как review observations,
не short-circuit старый генеративный аудит и не выключают его captcha/safety
policy. Старые deterministic fast paths остаются прежними.

Отдельный локальный review gate `repeated-budget-offer-v1` допускает
к Decision автора независимо от возраста в чате только при узком явном
предложении дополнительной суммы с валютой, рекламной формулировкой и
призывом написать на Telegram-username и наличии не менее трёх одинаковых
авторских сообщений в одном чате за 24 часа. Повторный ingest того же ID,
пересылка, reply, quote и удалённые ботом сообщения не дают повторного
доказательства. IDs двух предыдущих сообщений остаются локальной provenance;
в Decision передаётся только минимальное число повторов.
Для установленного автора ограниченный запрос числа сообщений возвращает
нижнюю границу, которая передаётся отдельным полем
`observed_message_count_at_least`, а не как точное
`observed_message_count`. Ветo ручной метки
`not_spam`, trusted admin и bot сохраняются; claim, completion и captcha
перепроверяют provenance. Это кандидат на существующую Decision-политику,
не самостоятельное основание для санкции: shadow ничего не применяет,
score_captcha зависит от оценки модели, порогов и существующих action gates.


Новый lexical view не меняет `unicode-spam-v2 model_text` обученного TF-IDF
и не расширяет старые правила дополнительной нормализацией. Структурные признаки
`spam-structure-v1` ограничены 4096 символами и сами не являются spam verdict.
Исключения для цитат, поиска работы и технической помощи задаются в versioned
`spam_features.toml`, а не новой коллекцией фраз в dispatcher.

## Семантика ручной маркировки спам-аккаунтов

`record_spam()` намеренно помечает **все сохранённые сообщения подтверждённого
спам-аккаунта**, а не только отдельный триггер. Это договорённость модерации:
фейковые аккаунты/userbots могут отправить несколько сообщений подряд, и вся
серия должна считаться относящейся к забаненному спам-источнику. Не удалять
массовую маркировку как «ошибочное загрязнение» и не переписывать writer без
отдельного требования владельца.

При этом `manual_owner_confirmation` на каждом сообщении — производная
**account-level** разметки, а не независимое решение человека по каждому тексту.
При оценке моделей не считать все штампы независимым message-level ground truth;
группировать по аккаунту/кампании и учитывать последнее решение. Если в ручной
выборке оказался ошибочно забаненный обычный участник, его `not_spam` отзывают
штатным writer без изменения общей политики. `@Channel_Bot` и `sender_chat`
не следует трактовать как отдельные человеческие аккаунты.

## Примеры аккаунтов в Decision

Для нового `spam_example_similarity` Decision input содержит не более пяти
коротких примеров из того же чата, не более одного текста на отдельный аккаунт.
Для ограничения SQL-работы рассматриваются не более 25 последних owner-labeled
аккаунтов и до 100 последних сообщений до label-event на каждого.
Берутся только последние `spam` labels от `owner_manual`/`owner_review` и
сообщения, stamped `manual_owner_confirmation` до решения владельца. Текущий
автор, боты, удалённые ботом сообщения и channel/sender-chat источники
исключаются; актуальный `not_spam` отзывает примеры. Тексты ограничены 280
символами и проходят тот же URL-redaction, что и существующий audit input.

Эти примеры подтверждают аккаунт, **не каждое сообщение отдельно**. Это явно
сказано модели. ID, label-event provenance и hash остаются только в private job
snapshot; provider получает только тексты. При изменении исходной метки или
сообщения snapshot становится stale до сохранения результата или CAPTCHA.

Отдельный вопрос оценивает сходство собственной кампании, но не создаёт
кандидата самостоятельно. Только для уже существующего Decision candidate и
при `spam_example_similarity >= 0.90`, `confidence >= 0.80` и непустом корпусе
добавляется 25 баллов к `decision_score` (cap 100). Цитата/обсуждение и остальные
действующие source, label, scope и CAPTCHA gates сохраняются; direct autoban
этим сигналом не разрешается. Изменение входит в `decision-score-v6`.

## Покрытие и бюджет

После ingest выполняется SQL/local наблюдение без Telegram profile refresh,
embedding и внешних запросов. Только настроенные `ingest && moderation` чаты;
не боты/администраторы, последние ручные `not_spam` veto, до 10 сообщений и
возраст в чате не более 72 часов. Установившиеся участники не создают поток
shadow jobs. Первый авторский текст новичка даёт контрольный пример:
служебные сообщения и media без текста не расходуют этот слот. Он определяется
по предыдущим непустым авторским текстам в том же чате, а не по общему
`message_count==1`. Последующие сообщения ставятся в очередь только при
lexical/obfuscation/contact сигнале. `initial_texts` позволяет расширить
контрольную выборку до первых десяти текстов без лексического условия.

Для коротких приглашений вида «Приму», «Приму к себе», «Есть время сегодня»,
«Кто в гости» добавлен **только Decision enqueue candidate**, когда у свежего
автора одновременно есть женская форма имени *или* доступен opt-in аватар.
Локальный признак не назначает спам-метку, капчу или бан и не обходит обычные
фильтры возраста, bot/admin/not_spam, бюджет и `enabled_for_chat`. Само
совпадение слов без профильного контекста не является классификацией. В Decision
передаётся boolean признак имени, не исходное имя; изображение — только
при `avatar_enabled` и успешной загрузке. Вопросы Decisions API уточнены для
завуалированных коммерческих приглашений, без добавления самостоятельной санкции.

`new-user-features-v5` добавляет слабое семейство `paid_engagement_offer`:
авторское предложение оплаты за отзывы, оценки, лайки, подписки или комментарии.
Оно не требует суммы или призыва в ЛС, но не является spam verdict. Как
`fresh_work_dm_funnel`, оно не заменяет generative audit и не попадает в его
prompt как deterministic evidence; legacy поле `work_contact_review` хранит
оба вида слабых наблюдений для совместимости. Анализ последних пяти текстов
позволяет запустить повторный аудит при новом конкретном сигнале, сохраняя
лимиты свежести и сообщений.

Production-пример и ограничения текущей action policy разобраны в
[разборе пропуска оплаты за отзывы](ANTISPAM_MISS_2026-11-13.md).

Каждый instance имеет собственный PostgreSQL backlog (по умолчанию 100) и
атомарный hourly budget (30 попыток, ошибки и retries тоже расходуют бюджет).
Ни enqueue, ни worker не работают при disabled. Новые версии конфигурации,
вопросов, модели и нормализации не используют старые pending jobs.
Лишние кандидаты при полном backlog пропускаются явно, без неограниченного накопления.

Вход содержит только собственный bounded/redacted текст автора, явную policy
чата и структурные признаки. Reply-parent и чужие цитируемые сообщения отдельно
не подмешиваются. URL редактируются существующим redactor; полные Telegram JSON,
имена, IDs и биография не передаются. Из имени передаётся только локальный boolean `feminine_first_name_pattern`, не строка. Аватар — отдельный opt-in, bounded cache
существующего Telegram profile photo; фотографии/голос/видео из сообщений не
отправляются. Признак наличия аватара и его версия входят в snapshot.

## Версии, состояния и отказ

Вопросы независимы: `unsolicited_promotion`, `work_solicitation`,
`private_contact_funnel`, `contextual_relevance`, `spam_campaign_type`,
`quoted_or_discussed_spam`. `noul` — P(yes), confidence не заменяет её.
Композиция в Rust не перемножает marginal probabilities. Вероятности, confidence,
usage, model, hash вопросов, normalization/policy versions и входа сохраняются.
Отсутствующий ответ, неизвестные категории, неверные distributions/types/score
закрывают запрос с `invalid_response`. Quote/неоднозначность даёт abstain;
`no_signal` не является ручной меткой ham.

Claim: `FOR UPDATE SKIP LOCKED`, общий external lease, монотонный fence.
При claim и завершении проверяется исходный текст, edit timestamp, последняя
ручная метка и версия аватара; устаревший ответ сохраняется как `stale`, не как
действующее решение. Потерянный lease не позволяет старому worker завершить
новый claim. Retry использует общий `ANALYSIS_RETRY`, HTTP400/401/403 и schema
errors terminal, 429/5xx/timeout retryable, максимум шесть claims. Source older
24h не отправляется обычным live worker. Ошибки не содержат provider body/ключ.
Внешняя ошибка не останавливает ingest и локальную классификацию.

Таблицы `moderation_text_observations`, `moderation_decision_jobs`,
`moderation_decision_budget` приватные. MCP views/manifest/grants не расширены.
Нельзя перепубликовывать эти строки через публичный SELECT.

## Конфигурация и эксплуатация

Секция `[moderation.decision]` описана в tracked profile example. Для instance:

1. Сохранить backup его profile, env, базы и бинарников; проверить обе community.
2. Подготовить migration-aware rollback binary со старым runtime и additive
   migration `20261112100000`. Старый binary без этой миграции запускать после
   применения нельзя: SQLx справедливо откажет из-за неизвестной applied migration.
3. Собрать один default-feature Ubuntu24.04 release и проверить SHA/checksums.
4. В private runtime profile добавить `enabled=true`,
   `external_processing_allowed=true`, `avatar_enabled=true` при разрешённой
   внешней обработке, `api_key_env="GEMINI_API_KEY"`, конкретную policy чата.
   Значение существующего ключа остаётся только в process environment.
5. Применить additive migration к обеим БД, установить один binary на оба
   instance и migration-aware MCP binaries, проверить активность/хеши/журнал.
6. Убедиться, что первые реальные jobs `succeeded`/объяснимый `stale`, budget
   соблюдён, provider failures не породили actions. Сравнивать queue и API latency
   отдельно, не выдавать время offline replay за live latency.

Для rollback достаточно `enabled=false` и restart соответствующего instance;
исторические assessments остаются. Для полного binary rollback использовать
только подготовленный migration-aware compatibility artifact. Ключи/биллинг
этим изменением не меняются. Оба чата подтверждены владельцем как публичные.

## Диагностика и воспроизводимость

`spam_decision trace OUTPUT CHAT MESSAGE` читает только настроенный scope в
read-only transaction, пишет private файл mode0600 (create-new). В нём исходное
Unicode/model представление, признаки, существующий job/assessment, policy,
captcha, удаления и Decision history. Неингестированное сообщение —
`not_ingested`, а не ошибка classifier. Текущее состояние не доказывает
исторический policy gate: для старых событий сверять журнал по времени/job.
Трасса дополнительно показывает текущие `decision.enabled`, `mode`,
`external_processing_allowed`, `avatar_enabled`, `initial_texts`, а также
`captcha_dry_run` и scope. Для конкретного пропуска сначала выяснять,
был ли `decision_enqueue`, затем `status/error_kind`, `captcha_verdict` и
пороги `score_captcha`; не делать вывод «Decision не вызывался» из отсутствия
капчи. Реальные runtime-конфиги ПВО/НедоNews нельзя выводить из example TOML.

`spam_decision probe --synthetic OUTPUT` делает максимум 12 запросов на
tracked regression fixtures, не читает чаты и не создаёт действий.
`spam_decision replay INPUT_JSONL OUTPUT` без сети пересчитывает lexical A/B
на замороженных текстах. Каждый row имеет hash; variants одного исходного
примера не являются независимыми наблюдениями. Replay трактует неизвестный
`label_level` как `author_weak`, а не message gold. Полный baseline включает
старый audit/policy, lexical A/B не выдаётся за его end-to-end recall.

Старые `manual_owner_confirmation` stamps **не message-level gold**: `record_spam`
штампует все сообщения автора. Для FPR/recall необходимы отдельные актуальные
ручные message labels, разбиение по автору/кампании/времени и отдельные instance
отчёты. Маленькие наборы normal (18/2 автора в предыдущем replay) не позволяют
включать новые санкции; при 0 FP верхняя 95% граница примерно `3/n`.
`spam_decision compare FROZEN_JSONL OUTPUT` сравнивает A/B/C/D на одинаковых
снимках: baseline берётся из замороженного решения, остальные варианты добавляют
local/Decision candidates; manual veto действует для всех. Проверяются instance,
source/question/model/policy/normalization versions и общий `context_hash`
(policy/avatar/доступный контекст), утечка групп между
partitions и дублирование источников. Выводятся recall/FPR/precision, FN по
campaign group, recall при review budget 5/10/25/50 в порядке поступления,
покрытие/abstentions, token usage, отдельные API/queue/action p50/p95/p99.
ECE/Brier считаются только для отдельно размеченного `noul` вопроса, а не из
confidence или author label. Стоимость без подтверждённого тарифа — unknown.
API error даёт abstain с fallback на baseline, не метку ham.
`enqueue-recent --limit N` (1..20) позволяет ограниченно проверить свежие
реальные сообщения своего instance, создавая только shadow jobs с теми же gates
и budget. Это не backfill старых санкций.

## Трасса реального пропуска 12 ноября 2026

В ПВО найдены три ingested сообщения с разреженным предложением подработки
(39 символов; обычные U+0020, без необычных пробелов). Возраст автора около
6–7 часов, итоговый count4. Генеративный аудит распознал work + DM; локальный
каскад дал `short_text`, старый lexical campaign отсутствовал.

Журнал UTC: 06:47:22 — score70, удаление подавлено `review_delivery_disabled`;
06:57:29 — score100, капча выдана, два сообщения удалены; 07:11:18 — score90,
`ineligible Telegram membership`. Третье сообщение не имеет bot-delete stamp.
Это подтверждённый локальный detection gap **и отдельные policy gates**,
а не три нераспознанных моделью сообщения. Новое правило не используется для
обхода этих защит или автоматического бана. Исторические данные не переразмечались.

## Внешние практики Decisions API в антиспаме (перенесено, дек. 2026)

Поиск по публичным внедрениям (Gemini Decision 1/2 в почте и UGC-модерации):

- **Асинхронный quarantine-гейт, не inline в потоке доставки.** Японский
  `llm_mail_gate` (Zenn, 2026-11-19) специально выносит Decision из mail-
  pipeline в поллер IMAP: сбой API не должен класть доставку; результат —
  перенос в Junk/Quarantine. У Anatase jobs уже асинхронны
  (`moderation_decision_jobs`), ingest не блокируется — принцип сохранён.
- **Трёхканальная маршрутизация по probability+confidence.** UGC-гайд
  (BigoLab, 2026-12-04) и GAS-кейсы Tanaike: `>=0.85` — reject,
  `0.35..0.85` или confidence<0.7 — human review, ниже — pass; порог никогда
  не ставится «>0.99». Перенесено: серая зона в `scoring::contribution`
  (prob>=0.35 либо prob>=0.2 при confidence<0.7 → review-кандидат с
  половинным весом, basis `grey_zone`; Abstain туда не попадает). У Anatase
  Decision никогда не даёт auto-ban (`auto_ban_eligible=false`), поэтому
  верхняя зона здесь — только captcha/review-кандидат.
- **Safety-400 не ретраить вслепую.** Тот же гайд и Laforge (glaforge.dev,
  2026-12-07): upstream safety-блок маппится в отдельный high-risk исход с
  аудитом; Laforge дополнительно рекурсивно бисектит батч, чтобы спасти
  остальные элементы. Перенесено частично: `Failure::SafetyBlocked`
  (классификация по статусным токенам ограниченного error-body, тело не
  сохраняется), не-retryable. Бисекция батча не применима: Anatase шлёт
  по одному сообщению автора, блокируется только его job.
- **Батчинг многих вопросов в один запрос / много элементов в один input.**
  iret.media (2026-11-27): 100 писем одним input и 300 вопросов — в разы
  быстрее генеративной модели, вход billed once; Laforge: gatekeeper перед
  дорогими шагами (embeddings/clustering иначе кластеризуют спам-кольца).
  У Anatase вопросы уже параллельны в одном запросе на сообщение; авторский
  батч первых текстов в один input (вместо job на текст) — отложен как
  рефакторинг service с сохранением `initial_texts`-семантики.
- **Калибровка и confidence как сигнал неопределённости.** GAS-кейсы:
  Decisions честно кладёт неоднозначные кейсы в середину (confidence 0.61)
  вместо угадайки; iret: 5 писем с confidence<0.7 ушли человеку, 3 из них
  были правильно топ-choice — порог тюнят под цену ошибки. У Anatase ECE
  считается только на размеченном `noul` в replay; confidence теперь также
  участвует в grey-zone гейте.
