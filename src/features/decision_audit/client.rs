//! Decisions API через универсальный крейт `decision-rs`: транспорт,
//! ретраи/дедлайны и валидация ответов — там, здесь только адаптер
//! конфига инстанса, allowlist входа и наши гейты. Ошибки не содержат
//! body, ключей или URL.
use crate::config_file::DecisionConfig;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

pub const QUESTIONS: &str = include_str!("questions.json");
pub const POLICY_VERSION: &str = "decision-score-v7";

/// Только содержательные поля уходят провайдеру. IDs provenance и mode/hash — private.
fn external_input(input: &Value) -> Value {
    let mut out = serde_json::Map::new();
    for key in [
        "author_message",
        "chat_policy",
        "topic_context",
        "profile_signals",
        "text_signals",
        "structural_features",
        "external_contacts",
        "spam_examples",
    ] {
        if let Some(value) = input.get(key) {
            out.insert(key.into(), value.clone());
        }
    }
    let mut out = Value::Object(out);
    for (field, keys) in [
        (
            "profile_signals",
            &[
                "version",
                "feminine_first_name_pattern",
                "avatar_observable",
                "telegram_id_spam_probability",
                "telegram_id_model_version",
                "evaluated_on_utc",
                "observed_message_count",
                "observed_message_count_at_least",
            ][..],
        ),
        ("topic_context", &["chat_topic", "post_topic"][..]),
        (
            "text_signals",
            &[
                "short_invitation",
                "priimu_bait",
                "rkn_vpn_context",
                "same_author_exact_offer_repeat_min",
            ][..],
        ),
    ] {
        if let Some(source) = input.get(field) {
            out[field] = Value::Object(
                keys.iter()
                    .filter_map(|key| source.get(*key).map(|v| ((*key).into(), v.clone())))
                    .collect(),
            );
        }
    }
    out
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Answer {
    Noul {
        noul: f64,
        confidence: f64,
    },
    Choice {
        choice: String,
        probabilities: BTreeMap<String, f64>,
        confidence: f64,
    },
    Score {
        score: f64,
        probabilities: BTreeMap<String, f64>,
        legend: BTreeMap<String, String>,
        confidence: f64,
    },
}
// Serde's internally tagged enum buffers content through deserialize_any.
// With serde_json arbitrary_precision (enabled by the migration core), raw
// decimal/exponent tokens are represented by private maps in that buffer.
// Decode the JSON tag, then deserialize the selected variant's typed fields
// directly. RawValue also supports the existing serde_json::from_value path
// and prevents actual wire objects masquerading as number sentinel maps.
impl<'de> Deserialize<'de> for Answer {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        decode_answer(raw.get()).map_err(serde::de::Error::custom)
    }
}

fn decode_answer(json: &str) -> serde_json::Result<Answer> {
    use serde_json::value::RawValue;

    #[derive(Deserialize)]
    struct Tag {
        #[serde(rename = "type")]
        kind: String,
    }
    #[derive(Deserialize)]
    struct Noul {
        #[serde(rename = "type")]
        _kind: String,
        noul: f64,
        confidence: f64,
    }
    #[derive(Deserialize)]
    struct Choice {
        #[serde(rename = "type")]
        _kind: String,
        choice: String,
        probabilities: BTreeMap<String, f64>,
        confidence: f64,
    }
    #[derive(Deserialize)]
    struct Score {
        #[serde(rename = "type")]
        _kind: String,
        score: f64,
        probabilities: BTreeMap<String, f64>,
        legend: BTreeMap<String, String>,
        confidence: f64,
    }

    // Internally tagged Serde also accepts a sequence with the tag first.
    // Keep that existing decoding behavior, while serialization remains a map.
    let kind = if json.starts_with('[') {
        let values: Vec<&RawValue> = serde_json::from_str(json)?;
        serde_json::from_str::<String>(
            values
                .first()
                .ok_or_else(|| <serde_json::Error as serde::de::Error>::missing_field("type"))?
                .get(),
        )?
    } else {
        serde_json::from_str::<Tag>(json)?.kind
    };
    match kind.as_str() {
        "noul" => {
            let Noul {
                noul, confidence, ..
            } = serde_json::from_str(json)?;
            Ok(Answer::Noul { noul, confidence })
        }
        "choice" => {
            let Choice {
                choice,
                probabilities,
                confidence,
                ..
            } = serde_json::from_str(json)?;
            Ok(Answer::Choice {
                choice,
                probabilities,
                confidence,
            })
        }
        "score" => {
            let Score {
                score,
                probabilities,
                legend,
                confidence,
                ..
            } = serde_json::from_str(json)?;
            Ok(Answer::Score {
                score,
                probabilities,
                legend,
                confidence,
            })
        }
        _ => Err(<serde_json::Error as serde::de::Error>::unknown_variant(
            &kind,
            &["noul", "choice", "score"],
        )),
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DecisionAssessment {
    pub answers: BTreeMap<String, Answer>,
    #[serde(default)]
    pub usage: Usage,
}
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct Usage {
    #[serde(default)]
    pub total_input_tokens: u64,
    #[serde(default)]
    pub total_output_tokens: u64,
    #[serde(default)]
    pub total_tokens: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowVerdict {
    ReviewCandidate,
    NoSignal,
    Abstain,
}

impl DecisionAssessment {
    /// Отдельное «приму» + уверенный оффтоп относительно известной темы.
    /// Имя, аватар и ID-risk — дополнительные признаки, не условия этого пути.
    pub fn off_topic_context_candidate(&self, input: &Value) -> bool {
        let topic = &input["topic_context"];
        let has_topic = ["chat_topic", "post_topic"]
            .iter()
            .any(|key| topic[*key].as_str().is_some_and(|s| !s.trim().is_empty()));
        self.captcha_verdict() == ShadowVerdict::NoSignal
            && has_topic
            && input["text_signals"]["priimu_bait"] == true
            && input["profile_signals"]["observed_message_count"]
                .as_i64()
                .is_some_and(|n| (1..=5).contains(&n))
            && matches!(self.answers.get("offtopic_message"),Some(Answer::Noul{noul,confidence}) if *noul>=0.9 && *confidence>=0.8)
    }

    pub fn captcha_verdict_for_input(&self, input: &Value) -> ShadowVerdict {
        if self.off_topic_context_candidate(input) {
            ShadowVerdict::ReviewCandidate
        } else {
            self.captcha_verdict()
        }
    }
    pub fn validate(&self) -> Result<(), Failure> {
        let questions: BTreeMap<String, Value> =
            serde_json::from_str(QUESTIONS).map_err(|_| Failure::InvalidResponse)?;
        if self.answers.keys().collect::<BTreeSet<_>>() != questions.keys().collect() {
            return Err(Failure::InvalidResponse);
        }
        for (id, answer) in &self.answers {
            let q = &questions[id];
            let valid = match answer {
                Answer::Noul { noul, confidence } => {
                    q["type"] == "noul" && probability(*noul) && probability(*confidence)
                }
                Answer::Choice {
                    choice,
                    probabilities,
                    confidence,
                } => {
                    q["type"] == "choice"
                        && probability(*confidence)
                        && q["criteria"].as_object().is_some_and(|criteria| {
                            probabilities.keys().collect::<BTreeSet<_>>()
                                == criteria.keys().collect::<BTreeSet<_>>()
                                && probabilities.get(choice).is_some_and(|chosen| {
                                    probabilities.values().all(|p| p <= &(chosen + 1e-6))
                                })
                        })
                        && distribution(probabilities)
                }
                Answer::Score {
                    score,
                    probabilities,
                    legend,
                    confidence,
                } => {
                    let criteria = q["criteria"].as_array();
                    q["type"] == "score"
                        && probability(*confidence)
                        && score.is_finite()
                        && criteria.is_some_and(|levels| {
                            let expected: BTreeSet<String> =
                                (0..levels.len()).map(|n| n.to_string()).collect();
                            probabilities.keys().cloned().collect::<BTreeSet<_>>() == expected
                                && legend.keys().cloned().collect::<BTreeSet<_>>() == expected
                                && levels.iter().enumerate().all(|(i, v)| {
                                    v.as_str() == Some(legend[&i.to_string()].as_str())
                                })
                                && *score >= 0.0
                                && *score <= levels.len().saturating_sub(1) as f64
                                && (*score
                                    - probabilities
                                        .iter()
                                        .map(|(k, p)| k.parse::<f64>().unwrap_or_default() * p)
                                        .sum::<f64>())
                                .abs()
                                    <= 0.05
                        })
                        && distribution(probabilities)
                }
            };
            if !valid {
                return Err(Failure::InvalidResponse);
            }
        }
        Ok(())
    }
    /// Для общей метрики учитываем суммарную массу рекламных классов:
    /// неопределённость между двумя типами рекламы не равна вероятности «не спам».
    pub fn captcha_verdict(&self) -> ShadowVerdict {
        if self.validate().is_err() {
            return ShadowVerdict::Abstain;
        }
        let probability = |id: &str| match &self.answers[id] {
            Answer::Noul { noul, .. } => *noul,
            _ => 0.0,
        };
        if probability("quoted_or_discussed_spam") >= 0.2 {
            return ShadowVerdict::Abstain;
        }
        let promotional_mass = match &self.answers["spam_campaign_type"] {
            Answer::Choice { probabilities, .. } => 1.0 - probabilities["none"],
            _ => return ShadowVerdict::Abstain,
        };
        let relevance = match &self.answers["contextual_relevance"] {
            Answer::Score { score, .. } => *score,
            _ => return ShadowVerdict::Abstain,
        };
        if promotional_mass >= 0.8
            && relevance <= 0.8
            && (probability("unsolicited_promotion") >= 0.8
                || probability("vpn_service_promotion") >= 0.8
                || (probability("work_solicitation") >= 0.8
                    && probability("private_contact_funnel") >= 0.8))
        {
            ShadowVerdict::ReviewCandidate
        } else {
            ShadowVerdict::NoSignal
        }
    }
    /// Независимые marginal probabilities не перемножаются. Сам по себе verdict не разрешает санкцию.
    pub fn verdict(&self) -> ShadowVerdict {
        if self.validate().is_err() {
            return ShadowVerdict::Abstain;
        }
        let noul = |id: &str| match self.answers.get(id) {
            Some(Answer::Noul { noul, .. }) => *noul,
            _ => 0.0,
        };
        if noul("quoted_or_discussed_spam") >= 0.2 {
            return ShadowVerdict::Abstain;
        }
        let (category, certainty) = match &self.answers["spam_campaign_type"] {
            Answer::Choice {
                choice, confidence, ..
            } => (choice.as_str(), *confidence),
            _ => return ShadowVerdict::Abstain,
        };
        let relevance = match &self.answers["contextual_relevance"] {
            Answer::Score { score, .. } => *score,
            _ => return ShadowVerdict::Abstain,
        };
        if category != "none"
            && certainty >= 0.5
            && relevance <= 0.8
            && (noul("unsolicited_promotion") >= 0.9
                || noul("vpn_service_promotion") >= 0.9
                || (noul("work_solicitation") >= 0.8 && noul("private_contact_funnel") >= 0.8))
        {
            ShadowVerdict::ReviewCandidate
        } else {
            ShadowVerdict::NoSignal
        }
    }
}
fn probability(p: f64) -> bool {
    p.is_finite() && (0.0..=1.0).contains(&p)
}
fn distribution(probs: &BTreeMap<String, f64>) -> bool {
    !probs.is_empty()
        && probs.values().all(|p| probability(*p))
        && (probs.values().sum::<f64>() - 1.0).abs() <= 0.025
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Timeout,
    Transport,
    Http(u16),
    /// Upstream safety block (400 с safety-кодом): не ретраить, не трактовать
    /// как обычный transport сбой; тело ошибки не сохраняется/логируется.
    SafetyBlocked,
    QuotaExceeded,
    InvalidResponse,
    Configuration,
    ImageUnavailable,
}
impl Failure {
    pub fn kind(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::Http(429) => "http_429",
            Self::Http(400) => "http_400",
            Self::Http(401 | 403) => "authentication",
            Self::Http(_) => "http_status",
            Self::SafetyBlocked => "safety_blocked",
            Self::QuotaExceeded => "quota_exceeded",
            Self::InvalidResponse => "invalid_response",
            Self::Configuration => "configuration",
            Self::ImageUnavailable => "image_unavailable",
        }
    }
    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::Timeout | Self::Transport | Self::ImageUnavailable | Self::Http(429 | 500..=599)
        )
    }
}

pub struct DecisionClient {
    client: decision_rs::Client,
    questions: decision_rs::Questions,
    score_legends: BTreeMap<String, Vec<String>>,
}

fn build_questions() -> anyhow::Result<(decision_rs::Questions, BTreeMap<String, Vec<String>>)> {
    let parsed: Value = serde_json::from_str(QUESTIONS)
        .map_err(|_| anyhow::anyhow!("invalid embedded decisions questions"))?;
    let object = parsed
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("invalid embedded decisions questions"))?;
    let mut builder = decision_rs::Questions::builder();
    let mut legends = BTreeMap::new();
    for (name, question) in object {
        let instructions = question["instructions"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("invalid embedded decisions questions"))?;
        match question["type"].as_str() {
            Some("noul") => {
                let criteria = &question["criteria"];
                builder = builder.predicate_with(
                    name,
                    instructions,
                    criteria["true_description"]
                        .as_str()
                        .ok_or_else(|| anyhow::anyhow!("invalid embedded decisions questions"))?,
                    criteria["false_description"]
                        .as_str()
                        .ok_or_else(|| anyhow::anyhow!("invalid embedded decisions questions"))?,
                );
            }
            Some("choice") => {
                let criteria = question["criteria"]
                    .as_object()
                    .ok_or_else(|| anyhow::anyhow!("invalid embedded decisions questions"))?;
                let options: Vec<(String, String)> = criteria
                    .iter()
                    .map(|(key, text)| (key.clone(), text.as_str().unwrap_or_default().to_owned()))
                    .collect();
                builder = builder.choice(name, instructions, options);
            }
            Some("score") => {
                let criteria = question["criteria"]
                    .as_array()
                    .ok_or_else(|| anyhow::anyhow!("invalid embedded decisions questions"))?;
                let levels: Vec<String> = criteria
                    .iter()
                    .map(|text| text.as_str().unwrap_or_default().to_owned())
                    .collect();
                builder = builder.score(
                    name,
                    instructions,
                    levels
                        .iter()
                        .enumerate()
                        .map(|(index, text)| (index.to_string(), text.clone())),
                );
                legends.insert(name.clone(), levels);
            }
            _ => return Err(anyhow::anyhow!("invalid embedded decisions questions")),
        }
    }
    let questions = builder
        .build()
        .map_err(|_| anyhow::anyhow!("invalid embedded decisions questions"))?;
    Ok((questions, legends))
}

impl DecisionClient {
    pub fn new(config: &DecisionConfig) -> anyhow::Result<Self> {
        config.validate()?;
        anyhow::ensure!(config.enabled, "decision client is disabled");
        let key = std::env::var(&config.api_key_env)
            .map_err(|_| anyhow::anyhow!("decision key missing"))?;
        anyhow::ensure!(!key.is_empty(), "decision key missing");
        // Ретраи и дедлайн у крейта отключены/зажаты нашими настройками:
        // бюджет вызовов инстанса считает ровно одну попытку на job.
        let mut settings = decision_rs::Settings::default();
        settings.timeout_ms = config.timeout_sec.saturating_mul(1000);
        settings.retry = decision_rs::RetryConfig::disabled();
        settings.max_inflight = 8;
        settings.limits.response_bytes = 256 * 1024;
        let model: decision_rs::Model = config
            .model
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid decision model"))?;
        let base = config.base_url.trim_end_matches('/');
        let client = if base == "https://generativelanguage.googleapis.com/v1beta" {
            decision_rs::Client::builder(decision_rs::Provider::Gemini)
                .api_key(key)
                .model(model)
                .settings(settings)
                .build()
        } else {
            let endpoint = decision_rs::Endpoint::gemini_decisions(&format!("{base}/decisions"))
                .map_err(|_| anyhow::anyhow!("invalid decision endpoint"))?;
            decision_rs::Client::for_endpoint_with(
                endpoint,
                decision_rs::Auth::ApiKey(key.into()),
                model,
                decision_rs::HttpClient::new()?,
                settings,
            )
        }
        .map_err(|_| anyhow::anyhow!("decision client misconfigured"))?;
        let (questions, score_legends) = build_questions()?;
        Ok(Self {
            client,
            questions,
            score_legends,
        })
    }
    pub async fn assess(
        &self,
        input: &Value,
        avatar: Option<&str>,
    ) -> Result<(DecisionAssessment, u64), Failure> {
        let external = external_input(input);
        let mut evidence =
            decision_rs::Input::json(&external).map_err(|_| Failure::Configuration)?;
        if let Some(data) = avatar {
            let bytes = BASE64.decode(data).map_err(|_| Failure::ImageUnavailable)?;
            let image = decision_rs::Image::try_from(bytes.as_slice())
                .map_err(|_| Failure::ImageUnavailable)?;
            evidence = evidence
                .with_image(image)
                .map_err(|_| Failure::Configuration)?;
        }
        let start = Instant::now();
        let response = self
            .client
            .ask(evidence, &self.questions)
            .await
            .map_err(map_error)?;
        let assessment = self.map_response(&response)?;
        assessment.validate()?;
        Ok((assessment, start.elapsed().as_millis() as u64))
    }

    fn map_response(
        &self,
        response: &decision_rs::DecisionResponse,
    ) -> Result<DecisionAssessment, Failure> {
        fn reported(
            distribution: &decision_rs::Distribution,
        ) -> Result<BTreeMap<String, f64>, Failure> {
            match distribution {
                decision_rs::Distribution::Reported(map) => {
                    Ok(map.iter().map(|(key, p)| (key.clone(), p.get())).collect())
                }
                decision_rs::Distribution::Unavailable => Err(Failure::InvalidResponse),
            }
        }
        let mut answers = BTreeMap::new();
        for (key, answer) in response.answers.iter() {
            let mapped = match answer {
                decision_rs::Answer::Predicate(predicate) => {
                    let noul = predicate.probability().get();
                    // decision-rs не отдаёт native confidence предиката;
                    // для Gemini confidence == max(noul, 1-noul).
                    Answer::Noul {
                        noul,
                        confidence: noul.max(1.0 - noul),
                    }
                }
                decision_rs::Answer::Choice(choice) => Answer::Choice {
                    choice: choice.choice().to_owned(),
                    probabilities: reported(choice.probabilities())?,
                    confidence: choice
                        .confidence()
                        .map(|c| c.get())
                        .ok_or(Failure::InvalidResponse)?,
                },
                decision_rs::Answer::Score(score) => {
                    let legend = self
                        .score_legends
                        .get(key)
                        .ok_or(Failure::InvalidResponse)?
                        .iter()
                        .enumerate()
                        .map(|(index, text)| (index.to_string(), text.clone()))
                        .collect();
                    Answer::Score {
                        score: score.score(),
                        probabilities: reported(score.probabilities())?,
                        legend,
                        confidence: score
                            .confidence()
                            .map(|c| c.get())
                            .ok_or(Failure::InvalidResponse)?,
                    }
                }
                _ => return Err(Failure::InvalidResponse),
            };
            answers.insert(key.clone(), mapped);
        }
        Ok(DecisionAssessment {
            answers,
            usage: Usage {
                total_input_tokens: response.meta.usage.input_tokens,
                total_output_tokens: response.meta.usage.output_tokens,
                total_tokens: response.meta.usage.total_tokens,
            },
        })
    }
}

fn map_error(error: decision_rs::Error) -> Failure {
    match error {
        decision_rs::Error::Timeout => Failure::Timeout,
        decision_rs::Error::Transport(_) | decision_rs::Error::Io(_) => Failure::Transport,
        decision_rs::Error::RateLimited { .. } => Failure::Http(429),
        // Дневная квота не лечится ретраями в пределах job'а; не жжём бюджет.
        decision_rs::Error::QuotaExceeded => Failure::QuotaExceeded,
        decision_rs::Error::Authentication => Failure::Http(401),
        decision_rs::Error::PermissionDenied => Failure::Http(403),
        decision_rs::Error::Api { status, code, .. } => {
            // Safety-400: upstream отклонил сам контент. Классифицируем по
            // машинному коду; тело в логи/БД не пишем, ретрая не делаем.
            let safety = code.is_some_and(|code| {
                let code = code.to_ascii_uppercase();
                code.contains("PROHIBITED") || code.contains("SAFETY")
            });
            if status == 400 && safety {
                Failure::SafetyBlocked
            } else {
                Failure::Http(status)
            }
        }
        // decision-rs для Gemini сворачивает safety-400 в InvalidInput с
        // статическим текстом про content filter; тело ответа не читаем.
        decision_rs::Error::InvalidInput(reason) => {
            if reason.contains("blocked") {
                Failure::SafetyBlocked
            } else {
                Failure::Http(400)
            }
        }
        decision_rs::Error::Refused { .. }
        | decision_rs::Error::Protocol { .. }
        | decision_rs::Error::InvalidSchema(_)
        | decision_rs::Error::StatisticsUnavailable => Failure::InvalidResponse,
        _ => Failure::Configuration,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, response::IntoResponse, routing::post};
    use serde_json::json;
    use std::time::Duration;
    fn sample() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap()
    }
    #[test]
    fn answer_json_numbers_are_typed_without_buffering() {
        let cases = [
            (
                r#"{"noul":1.25e-1,"confidence":1,"type":"noul"}"#,
                r#"{"type":"noul","noul":0.125,"confidence":1.0}"#,
            ),
            (
                r#"{"choice":"a","type":"choice","probabilities":{"a":7.5e-1,"b":0.25},"confidence":0.75}"#,
                r#"{"type":"choice","choice":"a","probabilities":{"a":0.75,"b":0.25},"confidence":0.75}"#,
            ),
            (
                r#"{"score":0.25,"probabilities":{"0":0.75,"1":2.5e-1},"legend":{"0":"a","1":"b"},"confidence":1,"type":"score"}"#,
                r#"{"type":"score","score":0.25,"probabilities":{"0":0.75,"1":0.25},"legend":{"0":"a","1":"b"},"confidence":1.0}"#,
            ),
        ];
        for (wire, expected) in cases {
            let expected: Value = serde_json::from_str(expected).unwrap();
            let from_wire: Answer = serde_json::from_str(wire).unwrap();
            assert_eq!(serde_json::to_value(from_wire).unwrap(), expected);
            let input: Value = serde_json::from_str(wire).unwrap();
            let from_value: Answer = serde_json::from_value(input).unwrap();
            assert_eq!(serde_json::to_value(from_value).unwrap(), expected);
        }
        let raw = r#"{"type":"noul","noul":-0,"confidence":0.12345678901234567}"#;
        let expected = 0.12345678901234567_f64.to_bits();
        for answer in [
            serde_json::from_str(raw).unwrap(),
            serde_json::from_value(serde_json::from_str(raw).unwrap()).unwrap(),
        ] {
            let Answer::Noul { noul, confidence } = answer else {
                panic!("expected noul");
            };
            assert_eq!(noul.to_bits(), (-0.0_f64).to_bits());
            assert_eq!(confidence.to_bits(), expected);
        }
        let assessment: DecisionAssessment = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        assert!(assessment.validate().is_ok());
        assert_eq!(assessment.verdict(), ShadowVerdict::NoSignal);
    }

    #[test]
    fn answer_json_tagged_sequences_and_unknown_fields_preserve_wire_contract() {
        let cases = [
            (
                r#"["noul",0.125,1]"#,
                r#"{"noul":0.125,"type":"noul","confidence":1,"extra":{"anything":true},"score":null}"#,
            ),
            (
                r#"["choice","a",{"a":0.75,"b":0.25},0.75]"#,
                r#"{"confidence":0.75,"choice":"a","probabilities":{"a":0.75,"b":0.25},"type":"choice","noul":"ignored"}"#,
            ),
            (
                r#"["score",0.25,{"0":0.75,"1":0.25},{"0":"a","1":"b"},1]"#,
                r#"{"type":"score","score":0.25,"probabilities":{"0":0.75,"1":0.25},"legend":{"0":"a","1":"b"},"confidence":1,"choice":null}"#,
            ),
        ];
        for (sequence, map) in cases {
            let a: Answer = serde_json::from_str(sequence).unwrap();
            let b: Answer = serde_json::from_str(map).unwrap();
            assert_eq!(
                serde_json::to_value(a).unwrap(),
                serde_json::to_value(b).unwrap()
            );
        }
    }

    #[test]
    fn answer_json_rejects_malformed_numbers_tags_and_duplicate_fields() {
        for wire in [
            r#"{"type":"noul","noul":"0.1","confidence":1}"#,
            r#"{"type":"noul","noul":null,"confidence":1}"#,
            r#"{"type":"noul","noul":true,"confidence":1}"#,
            r#"{"type":"noul","noul":[],"confidence":1}"#,
            r#"{"type":"noul","noul":{"$serde_json::private::Number":"0.1"},"confidence":1}"#,
            r#"{"type":"choice","choice":"a","probabilities":{"a":{"$serde_json::private::Number":"1"}},"confidence":1}"#,
            r#"{"type":"score","score":1e999,"probabilities":{"0":1},"legend":{"0":"a"},"confidence":1}"#,
            r#"{"type":"noul","noul":0.1}"#,
            r#"{"type":"noul","type":"noul","noul":0.1,"confidence":1}"#,
            r#"{"type":"noul","noul":0.1,"noul":0.2,"confidence":1}"#,
            r#"{"type":"unknown","noul":0.1,"confidence":1}"#,
            r#"{"type":{"noul":null},"noul":0.1,"confidence":1}"#,
            r#"{"noul":0.1,"confidence":1}"#,
            r#"["noul",0.1]"#,
            r#"[]"#,
        ] {
            assert!(serde_json::from_str::<Answer>(wire).is_err(), "{wire}");
        }
        let value = json!({
            "type": "noul",
            "noul": {"$serde_json::private::Number": "0.1"},
            "confidence": 1,
        });
        assert!(serde_json::from_value::<Answer>(value).is_err());
    }

    #[test]
    fn validates_types_distributions_and_atomic_targets() {
        let base = sample();
        let valid: DecisionAssessment = serde_json::from_value(base.clone()).unwrap();
        assert!(valid.validate().is_ok());
        assert_eq!(valid.verdict(), ShadowVerdict::NoSignal);
        let mut invalid = base.clone();
        invalid["answers"]
            .as_object_mut()
            .unwrap()
            .remove("work_solicitation");
        assert!(
            serde_json::from_value::<DecisionAssessment>(invalid)
                .unwrap()
                .validate()
                .is_err()
        );
        for (path, value) in [("noul", json!(1.1)), ("confidence", json!(-1))] {
            let mut invalid = base.clone();
            invalid["answers"]["work_solicitation"][path] = value;
            assert!(
                serde_json::from_value::<DecisionAssessment>(invalid)
                    .unwrap()
                    .validate()
                    .is_err()
            );
        }
        let mut wrong = base.clone();
        wrong["answers"]["contextual_relevance"]["probabilities"]["0"] = json!(0.5);
        assert!(
            serde_json::from_value::<DecisionAssessment>(wrong)
                .unwrap()
                .validate()
                .is_err()
        );
        let mut wrong = base.clone();
        wrong["answers"]["spam_campaign_type"]["choice"] = json!("unknown");
        assert!(
            serde_json::from_value::<DecisionAssessment>(wrong)
                .unwrap()
                .validate()
                .is_err()
        );
        // confidence=0.99 при noul=0.01 не является вероятностью спама.
        assert!(valid.answers.values().all(|a| match a {
            Answer::Noul { noul, confidence } => *noul == 0.01 && *confidence == 0.99,
            _ => true,
        }));
        let mut uncertain = base;
        uncertain["answers"]["quoted_or_discussed_spam"]["noul"] = json!(0.8);
        assert_eq!(
            serde_json::from_value::<DecisionAssessment>(uncertain)
                .unwrap()
                .verdict(),
            ShadowVerdict::Abstain
        );
    }
    async fn mock(
        status: u16,
        body: Value,
        slow: bool,
    ) -> (DecisionClient, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/decisions", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/decisions",
            post(move |Json(request): Json<Value>| {
                let response = body.clone();
                async move {
                    assert_eq!(request["model"], "test-decision");
                    assert!(request["questions"]["unsolicited_promotion"].is_object());
                    assert!(request["input"].is_string() || request["input"].is_array());
                    if slow {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    (
                        axum::http::StatusCode::from_u16(status).unwrap(),
                        Json(response),
                    )
                        .into_response()
                }
            }),
        );
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let endpoint = decision_rs::Endpoint::gemini_decisions(&endpoint).unwrap();
        let mut settings = decision_rs::Settings::default();
        settings.timeout_ms = if slow { 75 } else { 2_000 };
        settings.retry = decision_rs::RetryConfig::disabled();
        let client = decision_rs::Client::for_endpoint_with(
            endpoint,
            decision_rs::Auth::ApiKey("test-key".into()),
            "test-decision".parse().unwrap(),
            decision_rs::HttpClient::new().unwrap(),
            settings,
        )
        .unwrap();
        let (questions, score_legends) = build_questions().unwrap();
        (
            DecisionClient {
                client,
                questions,
                score_legends,
            },
            handle,
        )
    }
    #[tokio::test]
    async fn native_wire_and_failures_are_not_ham() {
        let (client, server) = mock(200, sample(), false).await;
        assert!(
            client
                .assess(&json!({"author_message":"fixture"}), None)
                .await
                .is_ok()
        );
        assert!(
            client
                .assess(&json!({"author_message":"fixture"}), Some("/9j/AA=="))
                .await
                .is_ok()
        );
        server.abort();
        for status in [400, 401, 429, 503, 302] {
            let (client, server) =
                mock(status, json!({"error":"do not log this body"}), false).await;
            assert_eq!(
                client.assess(&json!({}), None).await.unwrap_err(),
                Failure::Http(status)
            );
            assert_eq!(
                Failure::Http(status).retryable(),
                matches!(status, 429 | 503)
            );
            server.abort();
        }
        // safety-400: отдельный не-ретраиваемый Failure, тело не пробрасывается
        let (client, server) = mock(400, json!({"error":{"code":"content_blocked"}}), false).await;
        let err = client.assess(&json!({}), None).await.unwrap_err();
        assert_eq!(err, Failure::SafetyBlocked);
        assert!(!err.retryable());
        assert_eq!(err.kind(), "safety_blocked");
        server.abort();
        let (client, server) = mock(200, json!({"answers":{}}), false).await;
        assert_eq!(
            client.assess(&json!({}), None).await.unwrap_err(),
            Failure::InvalidResponse
        );
        server.abort();
        let (client, server) = mock(200, sample(), true).await;
        assert_eq!(
            client.assess(&json!({}), None).await.unwrap_err(),
            Failure::Timeout
        );
        server.abort();
    }
}

#[cfg(test)]
mod topic_context_tests {
    use super::*;
    use serde_json::json;
    fn context() -> Value {
        json!({"topic_context":{"chat_topic":"Rust","post_topic":null},
          "profile_signals":{"observed_message_count":1},
          "text_signals":{"priimu_bait":true,"short_invitation":false,"rkn_vpn_context":true}})
    }
    fn off_topic() -> DecisionAssessment {
        let mut a: DecisionAssessment = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        a.answers.insert(
            "offtopic_message".into(),
            Answer::Noul {
                noul: 0.95,
                confidence: 0.95,
            },
        );
        a
    }
    #[test]
    fn priimu_offtopic_captcha_needs_topic_and_newcomer_but_not_profile() {
        let a = off_topic();
        let input = context();
        assert_eq!(a.captcha_verdict(), ShadowVerdict::NoSignal);
        assert_eq!(
            a.captcha_verdict_for_input(&input),
            ShadowVerdict::ReviewCandidate
        );
        for (path, value) in [
            ("/topic_context/chat_topic", Value::Null),
            ("/profile_signals/observed_message_count", json!(0)),
            ("/profile_signals/observed_message_count", json!(6)),
            ("/text_signals/priimu_bait", json!(false)),
            ("/text_signals/priimu_bait", Value::Null),
        ] {
            let mut invalid = input.clone();
            *invalid.pointer_mut(path).unwrap() = value;
            assert_eq!(
                a.captcha_verdict_for_input(&invalid),
                ShadowVerdict::NoSignal,
                "{path}"
            );
        }
        let mut post_topic = input.clone();
        post_topic["topic_context"]["chat_topic"] = Value::Null;
        post_topic["topic_context"]["post_topic"] = json!("Ownership");
        assert_eq!(
            a.captcha_verdict_for_input(&post_topic),
            ShadowVerdict::ReviewCandidate
        );
        // Старая ветка «имя+аватар разрешают оффтоп» удалена.
        let mut profile_only = input.clone();
        profile_only["text_signals"]["priimu_bait"] = json!(false);
        profile_only["text_signals"]["short_invitation"] = json!(true);
        profile_only["profile_signals"]["feminine_first_name_pattern"] = json!(true);
        profile_only["profile_signals"]["avatar_observable"] = json!(true);
        profile_only["profile_signals"]["telegram_id_spam_probability"] = json!(0.99);
        profile_only["profile_signals"]["telegram_id_model_version"] = json!("synthetic");
        assert_eq!(
            a.captcha_verdict_for_input(&profile_only),
            ShadowVerdict::NoSignal
        );
        // Дополнительные признаки не мешают и не обязательны.
        let mut with_profile = input.clone();
        with_profile["profile_signals"]["feminine_first_name_pattern"] = json!(true);
        with_profile["profile_signals"]["avatar_observable"] = json!(true);
        with_profile["profile_signals"]["telegram_id_spam_probability"] = json!(0.99);
        with_profile["profile_signals"]["telegram_id_model_version"] = json!("synthetic");
        assert_eq!(
            a.captcha_verdict_for_input(&with_profile),
            ShadowVerdict::ReviewCandidate
        );
        for (noul, confidence) in [(0.899, 0.95), (0.95, 0.799)] {
            let mut weak = off_topic();
            weak.answers
                .insert("offtopic_message".into(), Answer::Noul { noul, confidence });
            assert_eq!(
                weak.captcha_verdict_for_input(&input),
                ShadowVerdict::NoSignal,
                "{noul}/{confidence}"
            );
        }
        let on_topic: DecisionAssessment = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        assert_eq!(
            on_topic.captcha_verdict_for_input(&input),
            ShadowVerdict::NoSignal
        );
        let mut quoted = off_topic();
        quoted.answers.insert(
            "quoted_or_discussed_spam".into(),
            Answer::Noul {
                noul: 0.2,
                confidence: 0.8,
            },
        );
        assert_eq!(
            quoted.captcha_verdict_for_input(&input),
            ShadowVerdict::Abstain
        );
    }
    #[test]
    fn bounded_historical_count_is_explicit_lower_bound_for_provider() {
        let input = json!({"profile_signals":{"observed_message_count_at_least":11},
            "_repeated_offer":{"prior_ids":[10001,10002]}});
        let external = external_input(&input);
        assert!(
            external["profile_signals"]
                .get("observed_message_count")
                .is_none()
        );
        assert_eq!(
            external["profile_signals"]["observed_message_count_at_least"],
            11
        );
        assert!(external.get("_repeated_offer").is_none());
    }
    #[test]
    fn outbound_topic_context_excludes_internal_identity_and_provenance() {
        let input = json!({"author_message":"fixture","topic_context":{"chat_topic":"Rust","post_topic":"Ownership","message_id":12345},
            "profile_signals":{"telegram_id_spam_probability":0.9,"first_name":"private-name","user_id":54321},
            "text_signals":{"priimu_bait":true,"short_invitation":false,"rkn_vpn_context":true},
            "spam_examples":["исторический текст [link]"],
            "_spam_example_sources":[{"author_id":54321,"label_event_id":777,"message_id":12345,"source_hash":"private-hash"}],
            "_post_context":{"message_id":12345,"source_channel_id":54321},"configuration_hash":"private-hash","score_captcha":true});
        let external = external_input(&input);
        assert_eq!(external["topic_context"]["post_topic"], "Ownership");
        assert_eq!(external["text_signals"]["rkn_vpn_context"], json!(true));
        assert_eq!(external["text_signals"]["priimu_bait"], json!(true));
        assert_eq!(
            external["spam_examples"],
            json!(["исторический текст [link]"])
        );
        for secret in [
            "12345",
            "54321",
            "777",
            "private-name",
            "private-hash",
            "score_captcha",
        ] {
            assert!(!external.to_string().contains(secret));
        }
    }
}
