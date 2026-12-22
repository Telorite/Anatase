//! Convert a ready PostgreSQL pgvector text value from the A shadow without
//! normalizing, quantizing, or silently dropping invalid dimensions.
const DIMENSIONS: usize = 512;

pub(super) fn project_gemma2(
    text: &str,
    actual_model: &str,
    expected_model: &str,
) -> Result<Vec<f32>, &'static str> {
    if expected_model.trim().is_empty() || actual_model != expected_model {
        return Err("Gemma2 embedding model differs from configured exact model");
    }
    if text.len() > DIMENSIONS * 32 + 2 {
        return Err("oversized Gemma2 vector text");
    }
    let body = text
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .ok_or("invalid pgvector syntax")?;
    let mut out = Vec::with_capacity(DIMENSIONS);
    for token in body.split(',') {
        if out.len() == DIMENSIONS {
            return Err("Gemma2 vector must have exactly 512 components");
        }
        let value: f32 = token.trim().parse().map_err(|_| "invalid Gemma2 float")?;
        if !value.is_finite() {
            return Err("nonfinite Gemma2 float");
        }
        out.push(value);
    }
    if out.len() != DIMENSIONS || out.iter().all(|&x| x == 0.0) {
        return Err("Gemma2 vector must have exactly 512 components and nonzero norm");
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_floats_without_normalization() {
        let mut values = vec![0.0_f32; DIMENSIONS];
        values[..5].copy_from_slice(&[-0.0, f32::MIN_POSITIVE, 0.12345679, -0.75, 4.0]);
        let text = format!(
            "[{}]",
            values
                .iter()
                .map(|x| x.to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
        let actual = project_gemma2(&text, "gemma2@sha", "gemma2@sha").unwrap();
        assert_eq!(
            actual.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
            values.iter().map(|x| x.to_bits()).collect::<Vec<_>>()
        );
    }

    #[test]
    fn rejects_model_shape_nonfinite_and_zero() {
        for (text, model, expected) in [
            ("[1]", "m", "m"),
            ("[1]", "other", "m"),
            ("[1]", "", ""),
            ("[NaN]", "m", "m"),
            ("[inf]", "m", "m"),
        ] {
            assert!(project_gemma2(text, model, expected).is_err());
        }
        let zeros = format!("[{}]", vec!["-0"; DIMENSIONS].join(","));
        assert!(project_gemma2(&zeros, "m", "m").is_err());
    }
}
