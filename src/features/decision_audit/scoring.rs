//! Вероятности Decision преобразуются в content-вклад, не в прямой ban verdict.
use super::{
    client::{Answer, DecisionAssessment, ShadowVerdict},
    contacts::ContactFeatures,
};
use crate::config_file::DecisionConfig;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
pub const VERSION: &str = "decision-score-v5";
const EXAMPLE_SIMILARITY_THRESHOLD: f64 = 0.9;
const EXAMPLE_CONFIDENCE_THRESHOLD: f64 = 0.8;
const EXAMPLE_SCORE_BONUS: i32 = 25;
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewBasis {
    #[default]
    None,
    Promotion,
    OfftopicWithContext,
    /// Серая зона внешней практики UGC-модерации: вероятность заметна, но ниже
    /// строгого promotion-порога, либо уверенность модели низкая.
    GreyZone,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Contribution {
    pub version: String,
    pub decision_score: i32,
    pub contact_score: i32,
    pub review_candidate: bool,
    pub semantic_probability: f64,
    #[serde(default)]
    pub spam_example_bonus: i32,
    #[serde(default)]
    pub review_basis: ReviewBasis,
}
pub fn contribution(
    a: &DecisionAssessment,
    contacts: &ContactFeatures,
    cfg: &DecisionConfig,
) -> Contribution {
    contribution_with_context(a, contacts, cfg, &Value::Null)
}

pub fn contribution_with_context(
    a: &DecisionAssessment,
    contacts: &ContactFeatures,
    cfg: &DecisionConfig,
    input: &Value,
) -> Contribution {
    let signal = |key: &str| match a.answers.get(key) {
        Some(Answer::Noul {
            noul, confidence, ..
        }) => (*noul, *confidence),
        _ => (0.0, 0.0),
    };
    let promotion = a.captcha_verdict() == ShadowVerdict::ReviewCandidate;
    let off_topic = a.off_topic_context_candidate(input);
    let (semantic, content_confidence) = if off_topic {
        signal("offtopic_message")
    } else {
        let direct = signal("unsolicited_promotion");
        let vpn = signal("vpn_service_promotion");
        let work = signal("work_solicitation");
        let contact = signal("private_contact_funnel");
        // Both components are required. Use the weaker probability and
        // confidence rather than multiplying independent marginals.
        let combined = (work.0.min(contact.0), work.1.min(contact.1));
        // Preserve the established VPN-over-direct tie break. The
        // conjunction supplies confidence only when it wins outright.
        let best = if vpn.0 >= direct.0 { vpn } else { direct };
        if combined.0 > best.0 { combined } else { best }
    };
    // Трёхканальная маршрутизация (внешняя практика Decisions-модерации):
    // строгий promotion — полный score; серая зона (prob>=0.35, либо prob>=0.2
    // при confidence<0.7) — review-кандидат с половинным весом; Abstain
    // (цитата/невалид) в серую зону не попадает.
    let grey_zone = !promotion
        && !off_topic
        && a.captcha_verdict() == ShadowVerdict::NoSignal
        && (semantic >= 0.35 || (semantic >= 0.2 && content_confidence < 0.7));
    let candidate = promotion || off_topic || grey_zone;
    let base_score = if promotion || off_topic {
        (semantic * f64::from(cfg.score_weight)).round() as i32
    } else if grey_zone {
        (semantic * f64::from(cfg.score_weight) * 0.5).round() as i32
    } else {
        0
    };
    // Similarity is supporting evidence only: it can strengthen an already
    // positive Decision candidate, but cannot create one by itself.
    let has_examples = input["spam_examples"]
        .as_array()
        .is_some_and(|examples| !examples.is_empty());
    let (example_probability, example_confidence) = signal("spam_example_similarity");
    let spam_example_bonus = if candidate
        && has_examples
        && example_probability >= EXAMPLE_SIMILARITY_THRESHOLD
        && example_confidence >= EXAMPLE_CONFIDENCE_THRESHOLD
    {
        EXAMPLE_SCORE_BONUS
    } else {
        0
    };
    Contribution {
        version: VERSION.into(),
        decision_score: base_score.saturating_add(spam_example_bonus).min(100),
        contact_score: if contacts.external_candidate() {
            cfg.external_contact_weight
        } else {
            0
        },
        review_candidate: candidate,
        semantic_probability: semantic,
        spam_example_bonus,
        review_basis: if promotion {
            ReviewBasis::Promotion
        } else if off_topic {
            ReviewBasis::OfftopicWithContext
        } else if grey_zone {
            ReviewBasis::GreyZone
        } else {
            ReviewBasis::None
        },
    }
}
impl Contribution {
    /// Только безопасные explainability-метки: raw answers/контакты остаются private.
    pub fn decision_signals(&self) -> Value {
        if self.decision_score == 0 {
            return json!([]);
        }
        let label = match self.review_basis {
            ReviewBasis::Promotion => "decision_promotion",
            ReviewBasis::OfftopicWithContext => "decision_offtopic_with_context",
            ReviewBasis::GreyZone => "decision_grey_zone",
            ReviewBasis::None => "decision_review",
        };
        json!([{"class":"decision_content","label":label,"score":self.decision_score,
            "coefficient":self.decision_score,"version":VERSION,"warning_strength":"strong",
            "spam_example_bonus":self.spam_example_bonus,"auto_ban_eligible":false}])
    }
    pub fn contact_signals(&self) -> Value {
        if self.contact_score == 0 {
            return json!([]);
        }
        json!([{"class":"contact_context","label":"outside_observed_chat_contact","coefficient":self.contact_score,
            "warning_strength":"supporting","membership_claim":"not_known_to_be_current_member","auto_ban_eligible":false}])
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn off_topic_alone_has_no_spam_or_captcha_authority() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["offtopic_message"]["noul"] = json!(0.99);
        let assessment: DecisionAssessment = serde_json::from_value(body).unwrap();
        assert!(assessment.validate().is_ok());
        assert_eq!(assessment.captcha_verdict(), ShadowVerdict::NoSignal);
        let c = contribution(
            &assessment,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
        );
        assert!(!c.review_candidate);
        assert_eq!(c.decision_score, 0);
    }
    #[test]
    fn grey_zone_probability_becomes_half_weight_review_candidate() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["unsolicited_promotion"]["noul"] = json!(0.5);
        let assessment: DecisionAssessment = serde_json::from_value(body).unwrap();
        assert_eq!(assessment.captcha_verdict(), ShadowVerdict::NoSignal);
        let c = contribution(
            &assessment,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
        );
        assert!(c.review_candidate);
        assert_eq!(c.review_basis, ReviewBasis::GreyZone);
        // половинный вес серой зоны: round(0.5 * 90 * 0.5) = 23 при дефолте
        assert_eq!(c.decision_score, 23);
    }
    #[test]
    fn low_confidence_moderate_probability_is_grey_zone() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["unsolicited_promotion"]["noul"] = json!(0.25);
        body["answers"]["unsolicited_promotion"]["confidence"] = json!(0.5);
        let assessment: DecisionAssessment = serde_json::from_value(body).unwrap();
        let c = contribution(
            &assessment,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
        );
        assert!(c.review_candidate);
        assert_eq!(c.review_basis, ReviewBasis::GreyZone);
    }
    #[test]
    fn grey_zone_uses_confidence_of_the_winning_content_signal() {
        let weak = (0.25, 0.6);
        let strong = (0.25, 0.9);
        let weaker = (0.22, 0.9);
        let absent = (0.0, 0.0);
        let cases = [
            ("direct wins", [weak, weaker, absent, absent], 0.25, true),
            ("VPN wins", [weaker, weak, absent, absent], 0.25, true),
            (
                "work confidence is lower",
                [weaker, weaker, weak, (0.3, 0.9)],
                0.25,
                true,
            ),
            (
                "contact confidence is lower",
                [weaker, weaker, (0.3, 0.9), weak],
                0.25,
                true,
            ),
            (
                "ignore losing confidence",
                [(0.22, 0.6), absent, strong, strong],
                0.25,
                false,
            ),
            (
                "both components required",
                [absent, absent, weak, absent],
                0.0,
                false,
            ),
            (
                "VPN wins single-signal tie",
                [weak, strong, absent, absent],
                0.25,
                false,
            ),
            (
                "direct wins tie with conjunction",
                [strong, absent, weak, weak],
                0.25,
                false,
            ),
            (
                "inclusive low boundary",
                [absent, absent, (0.2, 0.6), strong],
                0.2,
                true,
            ),
            (
                "confidence boundary",
                [absent, absent, (0.2, 0.7), strong],
                0.2,
                false,
            ),
            (
                "probability overrides confidence",
                [absent, absent, (0.35, 0.9), (0.4, 0.9)],
                0.35,
                true,
            ),
        ];
        for (case, answers, semantic, expected_candidate) in cases {
            let mut input: Value = serde_json::from_str(include_str!(
                "../../../tests/fixtures/decision_response.json"
            ))
            .unwrap();
            for (key, (noul, confidence)) in [
                "unsolicited_promotion",
                "vpn_service_promotion",
                "work_solicitation",
                "private_contact_funnel",
            ]
            .into_iter()
            .zip(answers)
            {
                input["answers"][key]["noul"] = json!(noul);
                input["answers"][key]["confidence"] = json!(confidence);
            }
            let assessment: DecisionAssessment = serde_json::from_value(input).unwrap();
            assert!(assessment.validate().is_ok(), "{case}");
            assert_eq!(
                assessment.captcha_verdict(),
                ShadowVerdict::NoSignal,
                "{case}"
            );
            let result = contribution(
                &assessment,
                &ContactFeatures::default(),
                &DecisionConfig::default(),
            );
            assert_eq!(result.semantic_probability, semantic, "{case}");
            assert_eq!(result.review_candidate, expected_candidate, "{case}");
            assert_eq!(
                result.review_basis,
                if expected_candidate {
                    ReviewBasis::GreyZone
                } else {
                    ReviewBasis::None
                },
                "{case}",
            );
        }
    }

    #[test]
    fn standalone_priimu_offtopic_qualifies_without_profile_signals() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["offtopic_message"]["noul"] = json!(0.95);
        body["answers"]["offtopic_message"]["confidence"] = json!(0.95);
        let assessment: DecisionAssessment = serde_json::from_value(body).unwrap();
        let input = json!({
            "topic_context":{"chat_topic":"Rust","post_topic":null},
            "profile_signals":{"observed_message_count":1},
            "text_signals":{"priimu_bait":true,"short_invitation":false}
        });
        let c = contribution_with_context(
            &assessment,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
            &input,
        );
        assert!(c.review_candidate);
        assert!(matches!(c.review_basis, ReviewBasis::OfftopicWithContext));
        assert_eq!(c.decision_score, 86);
        assert_eq!(c.semantic_probability, 0.95);

        let mut without_token = input;
        without_token["text_signals"]["priimu_bait"] = json!(false);
        let c = contribution_with_context(
            &assessment,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
            &without_token,
        );
        assert!(!c.review_candidate);
        assert_eq!(c.decision_score, 0);
    }

    #[test]
    fn implicit_adult_promotion_can_qualify_for_captcha_review() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["unsolicited_promotion"]["noul"] = json!(0.96);
        body["answers"]["contextual_relevance"]["score"] = json!(0.0);
        body["answers"]["contextual_relevance"]["probabilities"] =
            json!({"0": 1.0, "1": 0.0, "2": 0.0});
        body["answers"]["spam_campaign_type"]["choice"] = json!("adult_promotion");
        body["answers"]["spam_campaign_type"]["probabilities"] = json!({
            "adult_promotion": 0.97, "none": 0.03, "work_dm_bait": 0.0,
            "financial_promotion": 0.0, "vpn_promotion": 0.0, "other_promotion": 0.0
        });
        let decision: DecisionAssessment = serde_json::from_value(body.clone()).unwrap();
        assert!(decision.validate().is_ok());
        assert_eq!(decision.captcha_verdict(), ShadowVerdict::ReviewCandidate);
        let c = contribution(
            &decision,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
        );
        assert!(c.review_candidate);
        assert_eq!(c.decision_score, 86);

        // Синтетический ответ с низкой вероятностью рекламы: это тест scoring,
        // не проверка распознавания текста/изображения внешней моделью.
        body["answers"]["unsolicited_promotion"]["noul"] = json!(0.1);
        let normal: DecisionAssessment = serde_json::from_value(body).unwrap();
        assert!(normal.validate().is_ok());
        assert_eq!(normal.captcha_verdict(), ShadowVerdict::NoSignal);
    }

    #[test]
    fn vpn_service_promotion_alone_can_qualify_through_same_gates() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["vpn_service_promotion"]["noul"] = json!(0.95);
        body["answers"]["contextual_relevance"]["score"] = json!(0.0);
        body["answers"]["contextual_relevance"]["probabilities"] =
            json!({"0": 1.0, "1": 0.0, "2": 0.0});
        body["answers"]["spam_campaign_type"]["choice"] = json!("vpn_promotion");
        body["answers"]["spam_campaign_type"]["probabilities"] = json!({
            "vpn_promotion": 0.95, "none": 0.05, "work_dm_bait": 0.0,
            "financial_promotion": 0.0, "adult_promotion": 0.0, "other_promotion": 0.0
        });
        let decision: DecisionAssessment = serde_json::from_value(body.clone()).unwrap();
        assert!(decision.validate().is_ok());
        assert_eq!(decision.captcha_verdict(), ShadowVerdict::ReviewCandidate);
        let c = contribution(
            &decision,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
        );
        assert!(c.review_candidate);
        assert_eq!(c.decision_score, 86);

        // relevance-гейт сохраняется: VPN по теме чата в strict не проходит.
        body["answers"]["contextual_relevance"]["score"] = json!(2.0);
        body["answers"]["contextual_relevance"]["probabilities"] =
            json!({"0": 0.0, "1": 0.0, "2": 1.0});
        let on_topic: DecisionAssessment = serde_json::from_value(body).unwrap();
        assert_eq!(on_topic.captcha_verdict(), ShadowVerdict::NoSignal);
    }

    #[test]
    fn contact_alone_and_quotes_do_not_authorize_captcha() {
        let mut a: DecisionAssessment = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        let contacts = ContactFeatures {
            unseen_usernames: 1,
            ..Default::default()
        };
        let c = contribution(&a, &contacts, &DecisionConfig::default());
        assert!(!c.review_candidate);
        assert_eq!(c.decision_score, 0);
        assert_eq!(c.contact_score, 8);
        a.answers.insert(
            "unsolicited_promotion".into(),
            Answer::Noul {
                noul: 0.99,
                confidence: 0.99,
            },
        );
        a.answers.insert(
            "quoted_or_discussed_spam".into(),
            Answer::Noul {
                noul: 0.9,
                confidence: 0.9,
            },
        );
        let c = contribution(&a, &contacts, &DecisionConfig::default());
        assert!(!c.review_candidate);
        assert_eq!(c.decision_score, 0);
    }

    #[test]
    fn confident_example_similarity_adds_twenty_five_only_to_an_existing_candidate() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["unsolicited_promotion"]["noul"] = json!(0.5);
        body["answers"]["spam_example_similarity"]["noul"] = json!(0.95);
        body["answers"]["spam_example_similarity"]["confidence"] = json!(0.9);
        let assessment: DecisionAssessment = serde_json::from_value(body).unwrap();
        assert!(assessment.validate().is_ok());
        let input = json!({"spam_examples":["bounded historical example"]});
        let contribution = contribution_with_context(
            &assessment,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
            &input,
        );
        assert!(contribution.review_candidate);
        assert_eq!(contribution.review_basis, ReviewBasis::GreyZone);
        assert_eq!(contribution.spam_example_bonus, 25);
        assert_eq!(contribution.decision_score, 48);
        assert_eq!(contribution.decision_signals()[0]["spam_example_bonus"], 25);

        // A confident match cannot create a review candidate when the regular
        // Decision policy has no signal.
        let mut no_signal: DecisionAssessment = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        no_signal.answers.insert(
            "spam_example_similarity".into(),
            Answer::Noul {
                noul: 0.99,
                confidence: 0.99,
            },
        );
        let no_signal = contribution_with_context(
            &no_signal,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
            &input,
        );
        assert!(!no_signal.review_candidate);
        assert_eq!(no_signal.spam_example_bonus, 0);
        assert_eq!(no_signal.decision_score, 0);
    }

    #[test]
    fn example_bonus_requires_examples_confidence_and_no_quote_abstention() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["unsolicited_promotion"]["noul"] = json!(0.5);
        body["answers"]["spam_example_similarity"]["noul"] = json!(0.95);
        body["answers"]["spam_example_similarity"]["confidence"] = json!(0.79);
        let low_confidence: DecisionAssessment = serde_json::from_value(body.clone()).unwrap();
        let with_examples = json!({"spam_examples":["historical example"]});
        assert_eq!(
            contribution_with_context(
                &low_confidence,
                &ContactFeatures::default(),
                &DecisionConfig::default(),
                &with_examples,
            )
            .spam_example_bonus,
            0
        );

        body["answers"]["spam_example_similarity"]["confidence"] = json!(0.9);
        let confident: DecisionAssessment = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(
            contribution_with_context(
                &confident,
                &ContactFeatures::default(),
                &DecisionConfig::default(),
                &Value::Null,
            )
            .spam_example_bonus,
            0
        );

        body["answers"]["quoted_or_discussed_spam"]["noul"] = json!(0.2);
        let quoted: DecisionAssessment = serde_json::from_value(body).unwrap();
        let contribution = contribution_with_context(
            &quoted,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
            &with_examples,
        );
        assert!(!contribution.review_candidate);
        assert_eq!(contribution.spam_example_bonus, 0);
        assert_eq!(contribution.decision_score, 0);
    }

    #[test]
    fn example_similarity_thresholds_are_inclusive_and_fail_closed_below_boundary() {
        for (similarity, confidence, expected_bonus) in
            [(0.90, 0.80, 25), (0.899, 0.80, 0), (0.90, 0.799, 0)]
        {
            let mut body: Value = serde_json::from_str(include_str!(
                "../../../tests/fixtures/decision_response.json"
            ))
            .unwrap();
            body["answers"]["unsolicited_promotion"]["noul"] = json!(0.5);
            body["answers"]["spam_example_similarity"]["noul"] = json!(similarity);
            body["answers"]["spam_example_similarity"]["confidence"] = json!(confidence);
            let assessment: DecisionAssessment = serde_json::from_value(body).unwrap();
            assert!(assessment.validate().is_ok());

            let contribution = contribution_with_context(
                &assessment,
                &ContactFeatures::default(),
                &DecisionConfig::default(),
                &json!({"spam_examples":["bounded historical example"]}),
            );
            assert!(contribution.review_candidate);
            assert_eq!(contribution.spam_example_bonus, expected_bonus);
            assert_eq!(contribution.decision_score, 23 + expected_bonus);
        }
    }

    #[test]
    fn example_bonus_never_pushes_decision_content_above_one_hundred() {
        let mut body: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/decision_response.json"
        ))
        .unwrap();
        body["answers"]["unsolicited_promotion"]["noul"] = json!(1.0);
        body["answers"]["contextual_relevance"]["score"] = json!(0.0);
        body["answers"]["contextual_relevance"]["probabilities"] =
            json!({"0": 1.0, "1": 0.0, "2": 0.0});
        body["answers"]["spam_campaign_type"]["choice"] = json!("adult_promotion");
        body["answers"]["spam_campaign_type"]["probabilities"] = json!({
            "adult_promotion": 1.0, "none": 0.0, "work_dm_bait": 0.0,
            "financial_promotion": 0.0, "vpn_promotion": 0.0, "other_promotion": 0.0
        });
        body["answers"]["spam_example_similarity"]["noul"] = json!(0.99);
        body["answers"]["spam_example_similarity"]["confidence"] = json!(0.99);
        let assessment: DecisionAssessment = serde_json::from_value(body).unwrap();
        assert!(assessment.validate().is_ok());
        let contribution = contribution_with_context(
            &assessment,
            &ContactFeatures::default(),
            &DecisionConfig::default(),
            &json!({"spam_examples":["historical example"]}),
        );
        assert!(contribution.review_candidate);
        assert_eq!(contribution.spam_example_bonus, 25);
        assert_eq!(contribution.decision_score, 100);
    }
}
