# Decision в общей оценке новичка

`moderation.decision.mode = "shadow"` сохраняет прежнее наблюдение без санкций.
`score_captcha` разрешает durable handoff в существующую ephemeral captcha;
зависит от включённых moderation, Decision, external processing и captcha.
Идентификаторы чата берутся только из конфигурации community.

## Метрика

```
score = min(100, baseline + max(legacy_content, decision_content)
                + avatar + personal_channel + external_reputation + contact)
decision_content = round(score_weight * semantic_probability)
```

Для рекламного основания `semantic_probability = max(promo, min(work, private_funnel))`.
Для отдельного контекстного оффтопа используется `offtopic_message`; дополнительные
обязательные условия описаны ниже. Эти основания не складываются.
Вероятности независимых вопросов не перемножаются. Для рекламного content-вклада нужны
валидные ответы, вероятность цитаты/обсуждения <0.2, relevance <=0.8,
суммарная вероятность рекламных категорий >=0.8 и promo >=0.8 либо
work/private_funnel >=0.8. Неопределённость между видами рекламы не исключает
рекламность. Shadow verdict сохраняет прежнюю более строгую классификацию.

Контактный supporting-вклад (по умолчанию 8, максимум 15) идёт отдельно.
Разбираются Telegram mention/text_mention entities с UTF-16 offsets;
code/pre/blockquote исключены. Собственные контакты и известные боты исключены.
Используются только история/снимки членства текущего чата. Неизвестный username
не считается доказанным non-member. Неоднозначный username не даёт вклад;
последний наблюдённый non-member отделён от неизвестного статуса.
Тег сам по себе не разрешает капчу: нужен положительный Decision verdict и общий
`moderation.captcha_threshold`. Legacy content и Decision content объединяются
максимумом, чтобы не учитывать один текст дважды.

## Короткие завуалированные приглашения

Для сообщений «Приму», «Приму к себе», «Есть время сегодня» и сходных
коротких приглашений предусмотрен дополнительный **кандидат на вызов Decision**,
если доступен локальный индикатор женской формы имени или разрешённый аватар.
Это не классификация пола и не доказательство рекламы. Внешний сервис получает
только boolean индикатор имени, исходную строку имени и username не получает.
При наличии изображения Decision должен учитывать видимые *коммерческие*
признаки, а не сам факт фотографии человека. Это не меняет пороги и последствия
выполнения капчи, не включает `enforce_enabled` и не создаёт direct autoban.

Если Decision вообще не поставлен в очередь, проверять `enabled`,
`external_processing_allowed`, разрешённый чат, возраст/число сообщений,
`initial_texts`, `moderation_text_observations` и budget/backlog.
Если job выполнен, но капчи нет, проверять `mode`, `captcha_enabled`,
`captcha_dry_run`, `captcha_verdict`, фактический score и action status.
Без трассы конкретного сообщения нельзя утверждать, какая проверка сработала.

## Выборка и действие

`initial_texts` (1..10) позволяет проверить первые N авторских текстов новичка
без словарного сигнала; служебные сообщения не занимают слот. Остальные тексты
проверяются при локальном, внешнем контактном или обфускационном сигнале.
Сохраняются существующие пределы возраста/числа сообщений новичка,
`max_calls_per_hour`, `max_pending_jobs`, consent, normal/admin/bot veto.
API attempt расходует бюджет даже при ошибке; retries ограничены.

Validated response атомарно создаёт action outbox; отдельный fenced claim
повторно проверяет исходный текст, edit, label, scope и policy hash, обновляет
канонические метрики и сравнивает порог. `captcha_dry_run` не вызывает Telegram.
`captcha_max_message_age_sec` (по умолчанию 600) запрещает ретроспективные вызовы
на старые сообщения. Не требуется завершение legacy generative audit. Если baseline/profile audit
завершился позже и общий балл пересёк порог, подпороговый положительный результат
Decision повторно обрабатывается без нового API-вызова.

Капча отправляется персональным ephemeral reply на собственный flagged comment.
После подтверждённого API ack/сохранения карточки удаляются только собственные
подтверждённые рекламные тексты, без соседних обычных сообщений. Ошибка доставки
не запускает TTL/cleanup/ban и не даёт публичного fallback. Правильный ответ
восстанавливает только ограничение бота. При `ban_on_failure=true` неуспех
доставленной капчи блокирует чат/комментарии без автоматического unban, в том
числе для автора вне группы. Прямого бана по одному Decision ответу нет.
Ephemeral API ack не доказывает прочтение на телефоне; Telegram read receipts нет.

Правка/удаление source или ручной normal отзывают вклад и pending challenge;
setup worker снимает только собственный mute. После доставки рост счётчика
сообщений не позволяет сбросить капчу. Чужие ограничения не снимаются; отменённый администратором mute не накладывается повторно.
Уже пройденная captcha сохраняет прежнюю политику `AlreadyPassed`.

## Включение и rollback

Применить обе additive migrations `20261113130000`, `20261113131500` к каждой
собственной БД. Historical migrations и публичный MCP manifest не меняются;
raw answers/outbox не выдаются read-only MCP роли.

В копии существующего профиля добавить, сохранив остальные настройки:

```toml
[moderation.decision]
# Остальные provider/consent/budget настройки прежние.
mode = "score_captcha"
score_weight = 90
external_contact_weight = 8
initial_texts = 10
ban_on_failure = true
captcha_max_message_age_sec = 600
```

До restart выполнить `validate_instance_config` с реальным окружением unit,
проверить captcha enabled, threshold, TTL, dry-run и нужный instance scope.
`validate_instance_config` не вызывает Telegram: admin permissions нужно проверить
отдельно до включения. Нужны `can_delete_messages` и `can_restrict_members`.
Для NedoNews active policy не включать: его прежний профиль/shadow сохранены.
Бинарники брать только из Ubuntu 24.04 release artifact. Сначала подготовить
migration-compatible rollback artifact с обеими новыми миграциями и старым
runtime: старый production binary без новых embedded migrations не стартует
после обновления SQLx ledger. Откатить профиль (удалить новые ключи при откате
старого parser) и использовать совместимый artifact; applied migrations не
удалять. Консервативный старый runtime обслуживает существующие challenges по
прежней expiry policy без нового permanent ban-on-failure.

Операционный контроль: action_status/error_kind, private metrics_json,
общие risk_decision_score/risk_contact_score, source revocations,
доставленные/пройденные/истёкшие challenges, бюджет/429 и возраст очереди.
Публичные карточки не содержат raw вероятностей или lookup-контактов.

## Проверка провайдера 13 ноября 2026

Отправлены 22 text-only запроса через официальный google-genai SDK и текущие
ключи/модели двух instance, с учётом их общего hourly budget; Telegram actions
не выполнялись. 13 положительных примеров: по одному тексту от 12 ранее вручную
размеченных спамеров плюс новый recruitment/contact пример. 9 отрицательных:
пять обычных авторов и четыре синтетических контроля (помощь с внешним тегом,
цитата спама, поиск работы, приветствие). Все ответы прошли Rust schema validation.
Медиана 327 мс, максимум 1116 мс; input 20699 tokens, output 0.

Прежний shadow verdict выделил 11/13 положительных и 0/9 отрицательных.
Два завуалированных movie/book funnel получили promo 0.911/0.884, но максимальная
отдельная рекламная категория была 0.499/0.430. Для общей метрики рекламная
масса учитывается суммарно: 13/13 положительных проходят semantic candidate,
0/9 отрицательных. При weight=90 content score составляет 80..88; 11/13
пересекают threshold=85 одним content, ещё двум нужен baseline >=3/5 либо
подтверждённый дополнительный вклад. Weight=95 оставляет один пример подпороговым
без baseline, weight=100 ловит все13 отдельно; эти значения не включены:
сохранена модель общей оценки и независимого supporting-вклада.

Это небольшая выборка с авторской разметкой, не независимый holdout и не оценка
популяционного FP. Text-only replay не проверяет avatars/весь production payload.
Нельзя заключать, что production recall=100% или что API ack означает прочтение
капчи пользователем. Полные тексты, ID и ответы сохранены только в private
диагностических файлах; в репозитории их нет.

## Проверка short-bait изменений до выкладки

`spam_decision trace` выводит `stage` по последней persisted Decision job
(максимальный ID); её ID — `decision_job_id`. Старый profile audit остаётся в
`legacy_audit_stage`. `not_enqueued` означает отсутствие сохранённой job:
причину можно уточнить только по observations/журналу, а не по текущему возрасту
пользователя. `failed`, `stale`, `abstain`, `no_signal`, `below_threshold`,
`action_pending`, `policy`, `delivery` и `issued` — разные результаты.
Все snapshots остаются в `persisted.decisions`; итог последнего snapshot не
отменяет факт выдачи капчи предыдущим. `unknown` требует ручной проверки,
новые persisted состояния не интерпретируются как отрицательный verdict.

Текущие настройки и `configuration_hash` показываются отдельно от исторических
jobs. Trace включает часовой бюджет, backlog limit, веса и допустимый возраст
сообщения для капчи. Совпадение текущего hash с job не восстанавливает состояние
участника и внешних сервисов в прошлом.

Hint нормализует bounded Unicode view и допускает завершающие эмодзи, но
не подменяет author_message и не выполняет действий. Если `initial_texts`
уже покрывает все тексты в newcomer window, hint не расширяет enqueue:
улучшение критериев модели нужно оценивать отдельно. Синтетический положительный
ответ в unit test проверяет scoring, а не способность внешней модели распознать
неоднозначное приглашение или фотографию.

| Инвариант | Контрпример / oracle | Проверка |
|---|---|---|
| Короткий второй текст может быть queued при `initial_texts=1` | `Приму` + локальная форма имени; ожидается одна job с правильными message/user IDs | PG `decision_shadow::assert_short_bait_profile_gate`, duplicate replay |
| Имя/аватар отдельно не создают дополнительный запрос | Обычная беседа или технический `Приму PR после тестов` | PG отрицательные контроли |
| Avatar opt-in и veto сохраняются | Фото при `avatar_enabled=false`, bot/admin/not_spam/age/count/disabled/external-processing gates | PG таблица случаев |
| Исходные имена, username и file IDs не уходят в input | Синтетические строки профиля отсутствуют в input; переданы только boolean | PG payload assertions |
| Unicode/эмодзи не обходят hint | Homoglyph, невидимый символ, эмодзи; длинный текст не становится коротким префиксом | Unit + PG |
| Отрицательный verdict не равен малому score или action gate | Независимые persisted fixtures для `no_signal`, `abstain`, positive below threshold, dry-run, issue | Unit `diagnostics` |

## ID-context, дата наблюдения и отдельный оффтоп

Decision получает существующую локальную `telegram_id_spam_probability`, версию
ID-модели, `evaluated_on_utc` (UTC-дата исходного сообщения), число наблюдаемых
сообщений и boolean имени. Сам Telegram ID и профильные строки не отправляются.
Эта вероятность — supporting context, не независимый разрешающий verdict.
Baseline и Decision используют общий адаптер датированной 4PL и общий словарь
разговорных форм имени. Исходное имя в БД не переписывается; алиас учитывается
чистым scorer с прежним коэффициентом имени. Сырой коэффициент ID по-прежнему
ограничен существующим максимумом 15: аналитическая проверка веса не включает
его повышение в production.

Необязательная `risk_profiles.<name>.telegram_id_time` задаёт:

```toml
# Только формат; параметры необходимо подтвердить на временном holdout.
reference_date = "2026-09-21"
midpoint_billion_per_day = 0.0
version = "reviewed-time-model-v1"
```

Эффективная граница равна `midpoint_billion + days_since_reference * drift`.
Допустим конечный drift 0..0.01 миллиардов ID/день; без секции модель полностью
сохраняет прежнее поведение. При положительном drift граница идёт вперёд,
фиксированный ID со временем получает меньшую ID-вероятность. Это поправка
наблюдаемого распределения, а не вычисление точной даты регистрации Telegram.
Версия эффективной модели включает дату и версию поправки. Изменение базовой
модели/поправки меняет Decision configuration hash и отзывает старые jobs.
Инвалидирование сохраняется даже при отсутствии подходящего нового claim.

`text_signals.short_invitation` отмечает ограниченные фразы, включая варианты
«встречусь», «приму мужчину», «свободна для встреч» с Unicode/эмодзи. Он служит
enqueue hint; обычные встречи с явным контекстом и технические дополнения
проверяются отрицательными контролями. Ключевые слова не начисляют content score.

`text_signals.priimu_bait` отмечает отдельный токен «приму» после bounded
Unicode-нормализации: «Приму», «Приму сегодня», «Приму для встречи». Это только
локальный hint для enqueue и отдельного контекстного основания; сам токен не
начисляет score и не разрешает санкцию. Женское имя, аватар и ID-risk могут
учитываться как дополнительные признаки, но не являются условиями этого пути.

Новый вопрос `offtopic_message` оценивает только текст относительно явно заданной
темы `topic_context.chat_topic`/`post_topic` и правил `chat_policy`.
Тема поста уточняет общую тему чата. Аватар, имя и ID-risk не доказывают оффтоп.
При неизвестной теме модель не должна уверенно объявлять сообщение
нетематическим. Ответ сохраняется как private evidence. Сам по себе оффтоп не
разрешает капчу. При явно известной теме, `priimu_bait`, off-topic
probability>=0.9 и confidence>=0.8, 1..5 наблюдаемых сообщений и quote veto<0.2
создаётся ReviewCandidate. Content-вклад тогда равен округлённому
`score_weight * off_topic_probability`; общая метрика должна пройти обычный
captcha_threshold. Это отдельное основание `offtopic_with_context`, не рекламная
метка и не разрешение прямого автобана. Обычный оффтоп без «приму» этот путь не
активирует; `contextual_relevance` сохраняет прежние рекламные критерии.

## Поддержка сходства с примерами спам-аккаунтов

При постановке Decision job добавляется до пяти коротких URL-redacted текстов
из того же чата, максимум один от каждого другого автора. Для bounded SQL-work
проверяются не более 25 последних owner-labeled аккаунтов и до 100 последних
сообщений каждого до label-event. Учитывается только актуальная owner-метка
`spam`; системные метки, удалённые ботом сообщения и текущая `not_spam`
correction не входят в корпус. `manual_owner_confirmation` — account-level provenance:
оно не подтверждает отдельно каждый выбранный текст. Это ограничение сообщается
модели. Идентификаторы label/message и source hashes хранятся только в private
snapshot; provider получает только тексты. Метка, edit или удаление исходного
сообщения отзывает snapshot до completion/action.

Независимый Noul-вопрос `spam_example_similarity` оценивает совпадение
отличительной кампании, а не общих слов или темы. Он **не создаёт candidate**:
только если обычный Decision scorer уже вернул `review_candidate`, список
непустой, вероятность сходства >=0.90 и её confidence >=0.80, к content score
добавляются 25 баллов (cap 100). `quoted_or_discussed_spam` остаётся veto;
общий `captcha_threshold`, freshness, `not_spam`, scope и прочие action gates
не меняются. Никакого прямого autoban этот сигнал не разрешает.

Policy version `decision-score-v7` меняет question hash и score semantics;
старые jobs не переиспользуются как ответы новой политики. Модель по-прежнему
`gemini-decision-2`; её калибровка отличается от Decision 1.

## VPN-ветка

Прод-кампании VPN делятся на два вида, и ни один не ловится общим
`unsolicited_promotion` надёжно: свежие аккаунты шлют псевдоотзывы
(«через iovpn норм тянет») парами в одной ветке — первый комментарий
создаёт контекст проблемы, второй «рекомендует» сервис; а также прямые
объявления вида «да, это снова реклама впн, 5 дней бесплатно» со ссылкой
на бота выдачи.

- Детерминированно (`new-user-features-v6`): бренд-токены подтверждённых
  кампаний (`iovpn/иовпн/io vpn/ofivpn/oflvpn/okoloio/kuklavpn` — список в
  `spam_features.toml`, пересматривается вручную) + advocacy/CTA признак
  у свежего автора (окна `max_messages`/`max_chat_age_seconds` общие для
  всех кампаний) → кампания `fresh_vpn_brand_promotion`, subtype
  `rkn_vpn_service_promotion`, без права автобана. Общее слово «vpn»
  токеном не является: в технических чатах это обсуждение. Негатив
  («не работает») и вопросы исключены через `exclude_any`.
- В Decision: отдельный noul `vpn_service_promotion` и категория
  `vpn_promotion` в `spam_campaign_type`. VPN-сигнал входит в semantic
  максимумом с promo и в OR-ветку строгого гейта на тех же условиях
  (масса рекламных категорий >= 0.8, relevance <= 0.8, veto цитаты);
  самостоятельного пути мимо этих ворот нет. `text_signals.rkn_vpn_context`
  — локальный bool «родительское сообщение спрашивает об ограничениях»
  (детектор `is_rkn_vpn_restriction_context`); текст родителя провайдеру
  не отправляется, bool фиксируется на enqueue в снимке входа.
  Самоирония «это снова реклама» со ссылкой на бота инструкцией
  `quoted_or_discussed_spam` трактуется как собственное продвижение.

Транспорт вызовов — универсальный крейт `decision-rs` (Gemini/OpenAI/
OpenRouter Jev/TypeSafe/Cloudflare) с отключёнными внутренними ретраями:
бюджет инстанса считает одну попытку на job, дедлайн задаёт
`timeout_sec`. Крейт не отдаёт native confidence предикатов, адаптер
выводит `confidence = max(p, 1-p)` (для Gemini совпадает с native);
валидация распределений и гейты остаются нашими. Крейт требует
Rust >= 1.99; CI и release собираются свежим stable.

Локальный вклад `decision-score-v5` берёт вероятность и confidence от
одного и того же победившего сигнала. Для связки «предложение работы +
вывод в личные сообщения» используются минимумы обеих оценок; прежний
приоритет VPN над общей рекламой при равенстве сохранён. Версия запроса
Decisions API и право на санкции не меняются.

## Стикерные эмбеддинги (shadow)

Рекламные кампании шлют стикер-картинку первым сообщением свежего
аккаунта: текста нет, в Decision job такое сообщение не попадает. Имена
паков и `file_unique_id` у волны одноразовые, одинаковая сама картинка.

При `moderation.decision.sticker_embeddings_enabled=true` наблюдение
eligible-автора ставит статичный regular-стикер в очередь
`sticker_message_embeddings`; локальная EmbeddingGemma-модель (та же, что
у аватаров спамеров) считает 512-вектор, воркер пишет готовые строки и
shadow-метрику `sticker_embedding_cluster_shadow` — число разных других
авторов с cosine >= 0.90 за 90 дней. Подсчёт точный: частичный B-tree отбирает
готовые строки нужной модели и периода, а cosine проверяется без top-K.
ANN здесь менял бы число уникальных авторов и не используется. Санкций, score и постановки в
Decision этот слой не меняет; анимированные/видео-стикеры и строки без
объекта стикера (импорт истории) не наблюдаются. Включение детерминированного
действия по кластерам требует отдельного решения по накопленным данным.

## Offline-проверка увеличенного ID-датасета

`scripts/evaluate_telegram_id_risk.py` читает только переданные private JSONL и
снимок реальной модели; SQL/сеть/запись production в нём отсутствуют. Запускать
в отдельном аналитическом venv с `scripts/requirements-id-risk-eval.txt`:

```sh
python tests/test_telegram_id_evaluation.py
python scripts/evaluate_telegram_id_risk.py PRIVATE_A.jsonl PRIVATE_B.jsonl \
  --runtime-model PRIVATE_RUNTIME.json --output PRIVATE_REPORT.json
```

Технические ID при необходимости передаются повторяемым `--exclude-id`; реальные
исключения и датасеты не включаются в репозиторий. Export обязан быть scoped к
соответствующим чатам и содержать только авторские сообщения людей. Один user ID
дедуплицируется между базами и не пересекает временные splits. В fit идут явные
owner account labels; legacy/system spam учитывается отдельно. Отсутствие метки
не равно ручной normal annotation: активные normal proxy (>=5 author messages)
явно выделены; ручные negative controls показываются отдельно.

Сравниваются deployed fixed, refit fixed и 4PL с неотрицательным временным drift.
Оптимизация использует [SciPy L-BFGS-B](https://docs.scipy.org/doc/scipy/reference/generated/scipy.optimize.minimize.html).
Train — до октября, validation — октябрь, test — ноябрь в зафиксированном срезе
2026 года; более старые наблюдения исключены из recent fit до июня. Это
ретроспективный split по первой наблюдаемой дате, а не prospective experiment:
поздняя разметка могла появиться после границы split. Даты и метод версионированы,
их нельзя незаметно переносить на следующий месяц. Вероятности case-control
выборки не выдаются за calibration всей популяции.

Sensitivity весов 15/20/25/30 пересчитывает сохранённый supporting coefficient
пропорционально весу: вариант 15 обязан в точности сохранять score. Это отдельная
оценка порога метрики, не replay исторических source/normal/member/action gates.
Повышение веса или включение временной поправки требует отдельного решения по
результатам, автоматически модель и runtime не перезаписываются.

Проверки: unit alias/date/validation и оффтоп без санкций; PostgreSQL privacy и
version fencing; synthetic end-to-end baseline=51 + Decision content=74 → общая
метрика=100 → existing captcha через Telegram stub. Этот E2E проверяет handoff
при положительном synthetic verdict, а не точность внешней модели.


### Ввод темы чата и поста

```toml
[moderation.decision]
chat_topic = "Разработка на Rust: код, библиотеки и инструменты"

[[moderation.decision.post_topics]]
discussion_chat_id = -1000000000001 # синтетический ID: заменить своим
post_message_id = 42              # сообщение auto-forward в discussion-чате
topic = "Владение, заимствование и lifetime в Rust"
```

Ручная тема поста применяется только к найденному исходному auto-forward из
настроенного source channel в этом же discussion-чате. Если override не задан,
берётся ограниченный отрывок исходного поста (512 символов, ссылки скрываются).
Родительские человеческие реплики и другие чаты не отправляются. Поиск идёт
только по цепочке reply, максимум 16 предков, с проверкой направления ID.
Нельзя назначить «темой поста» последнюю или соседнюю запись чата.

Provenance ID/hash хранятся только в private `_post_context`; outbound allowlist
исключает их, mode/config hash и неразрешённые поля профиля из provider input.
Перед claim/completion/action и после выдачи капчи проверяется hash исходного
поста. Его правка/удаление отзывает основание; TTL не банит по устаревшей теме.
Все остальные veto, source leases, normal/admin/bot и dry-run gates сохраняются.

Обычная беседа не приводит к капче по одному off-topic ответу. Проверки включают
как положительное сочетание признаков, так и отсутствие темы, низкий ID-risk,
отсутствие профильного подтверждения, старшего участника и цитирование спама.
E2E с Telegram stub подтверждает off-topic handoff без promo verdict и отмену
капчи после изменения поста без бана.

## Отправка от имени канала

`@Channel_Bot` — технический proxy sender Telegram. За каналом может стоять
человек, но proxy ID не является ID этого человека. Явная проверка стабильного
ID применяется даже при отсутствии `profile.is_bot`: такой sender исключён из
личного newcomer audit/Decision и автоматических санкций/капчи по аккаунту.
Username не используется как основание исключения. Старые Decision snapshots
такого sender не проходят current-source check.

Сами сообщения, `sender_chat`, источник канала и post context сохраняются.
Это не разрешение считать содержимое канала безопасным и не установление
личности администратора. Модерация канала требует отдельного channel scope;
личный ID-risk, аватар или капча proxy-аккаунта к человеку за каналом неприменимы.
