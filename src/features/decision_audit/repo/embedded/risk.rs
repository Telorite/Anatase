//! Pure profile-risk projection corresponding to merge_decision_risk_metrics.
//! No database writer or action executor is enabled here. The caller must
//! supply the stored OLD and proposed NEW risk components from one transaction.
use anyhow::{Result, ensure};
use serde_json::{Value, json};

#[derive(Debug, Clone, PartialEq)]
pub struct RiskComponent {
    pub score: i32,
    pub signals: Vec<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RiskProjection {
    pub baseline: RiskComponent,
    pub first_message: RiskComponent,
    pub avatar: RiskComponent,
    pub personal_channel: RiskComponent,
    pub external: RiskComponent,
    pub decision: RiskComponent,
    pub contact: RiskComponent,
    pub score: i32,
    pub level: String,
    pub breakdown: Vec<Value>,
}

/// The exact OLD/NEW trigger guard is significant: clearing a previously
/// positive Decision component recomputes the legacy aggregate, whereas an
/// unrelated legacy write with zero contribution leaves its aggregate alone.
/// Invalid or unsupported signal layout fails without changing NEW.
pub fn merge_decision_risk_metrics(
    old: Option<&RiskProjection>,
    new: &mut RiskProjection,
) -> Result<()> {
    ensure!(
        (0..=100).contains(&new.decision.score) && (0..=15).contains(&new.contact.score),
        "invalid Decision component bounds"
    );
    let active = new.decision.score > 0
        || new.contact.score > 0
        || old.is_some_and(|p| p.decision.score > 0 || p.contact.score > 0);
    if !active {
        return Ok(());
    }
    let sum = new
        .baseline
        .score
        .max(0)
        .checked_add(new.first_message.score.max(new.decision.score))
        .and_then(|v| v.checked_add(new.avatar.score))
        .and_then(|v| v.checked_add(new.personal_channel.score))
        .and_then(|v| v.checked_add(new.external.score))
        .and_then(|v| v.checked_add(new.contact.score))
        .ok_or_else(|| anyhow::anyhow!("profile risk integer overflow"))?;
    let score = sum.min(100);
    let level = if score >= 70 {
        "high"
    } else if score >= 40 {
        "medium"
    } else {
        "low"
    };
    let mut breakdown = Vec::new();
    for component in [
        &new.baseline,
        &new.first_message,
        &new.avatar,
        &new.personal_channel,
        &new.external,
    ] {
        breakdown.extend_from_slice(&component.signals);
    }
    if new.decision.score > 0 {
        let mut decision = new.decision.signals.clone();
        // PG source fixture proves scalar first entries remain unchanged by
        // nested jsonb_set. An array at that position has a non-integer
        // path component and is not a supported writer input.
        if let Some(first) = decision.first_mut() {
            ensure!(
                !first.is_array(),
                "unsupported nested Decision signal array"
            );
            if let Some(object) = first.as_object_mut() {
                let coefficient = new
                    .decision
                    .score
                    .checked_sub(new.first_message.score)
                    .ok_or_else(|| anyhow::anyhow!("profile overlap integer overflow"))?
                    .max(0);
                object.insert("coefficient".into(), json!(coefficient));
            }
        }
        breakdown.extend(decision);
    }
    breakdown.extend_from_slice(&new.contact.signals);
    new.score = score;
    new.level = level.into();
    new.breakdown = breakdown;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn component(score: i32, name: &str) -> RiskComponent {
        RiskComponent {
            score,
            signals: vec![json!({"signal": name, "coefficient": score})],
        }
    }
    fn projection() -> RiskProjection {
        RiskProjection {
            baseline: component(5, "baseline"),
            first_message: component(30, "first"),
            avatar: component(5, "avatar"),
            personal_channel: component(0, "channel"),
            external: component(0, "external"),
            decision: RiskComponent {
                score: 0,
                signals: vec![],
            },
            contact: RiskComponent {
                score: 0,
                signals: vec![],
            },
            score: 99,
            level: "legacy".into(),
            breakdown: vec![json!("legacy")],
        }
    }
    #[test]
    fn trigger_guard_dominance_threshold_and_revocation() {
        let old = projection();
        let mut p = old.clone();
        merge_decision_risk_metrics(Some(&old), &mut p).unwrap();
        assert_eq!(p, old);
        p.decision = component(60, "decision");
        p.contact = component(5, "contact");
        merge_decision_risk_metrics(Some(&old), &mut p).unwrap();
        assert_eq!((p.score, p.level.as_str()), (75, "high"));
        assert_eq!(p.breakdown[5]["coefficient"], 30);
        assert_eq!(p.breakdown[6], p.contact.signals[0]);
        assert_eq!(p.decision.signals[0]["coefficient"], 60);
        let active = p.clone();
        p.decision = RiskComponent {
            score: 0,
            signals: vec![],
        };
        p.contact = RiskComponent {
            score: 0,
            signals: vec![],
        };
        merge_decision_risk_metrics(Some(&active), &mut p).unwrap();
        assert_eq!((p.score, p.level.as_str()), (40, "medium"));
        assert_eq!(p.breakdown.len(), 5);
        p.decision = component(10, "decision");
        merge_decision_risk_metrics(None, &mut p).unwrap();
        assert_eq!(p.score, 40);
        assert_eq!(p.breakdown[5]["coefficient"], 0);
        p.decision.score = 100;
        merge_decision_risk_metrics(None, &mut p).unwrap();
        assert_eq!(p.score, 100);
    }
    #[test]
    fn invalid_projection_never_partially_mutates() {
        let mut p = projection();
        p.contact.score = 16;
        let snapshot = p.clone();
        assert!(merge_decision_risk_metrics(None, &mut p).is_err());
        assert_eq!(p, snapshot);
        p.contact.score = 0;
        p.decision = RiskComponent {
            score: 10,
            signals: vec![json!([])],
        };
        let snapshot = p.clone();
        assert!(merge_decision_risk_metrics(None, &mut p).is_err());
        assert_eq!(p, snapshot);
    }
}
