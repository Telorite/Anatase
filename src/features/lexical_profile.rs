//! Explicit compatibility profile for the measured production-compatible
//! PG16.14/Debian12 glibc2.36 locale.
//! No process-global locale, host libc dependency, unsafe FFI, or handwritten
//! character exceptions. Different source identities/fingerprints must use a
//! separately validated profile; they are not silently accepted.
#[path = "lexical_profile/pg16_glibc236.rs"]
mod pg16_glibc236;
use pg16_glibc236::{FINGERPRINT, RANGES, SCALAR_COUNT, SOURCE_TSV_SHA256};
#[cfg(feature = "search-turso")]
#[path = "lexical_profile/pg16_glibc236_upper.rs"]
mod pg16_glibc236_upper;
#[cfg(feature = "search-turso")]
use pg16_glibc236_upper::{
    UPPER_FINGERPRINT, UPPER_RANGES, UPPER_SCALAR_COUNT, UPPER_SOURCE_TSV_SHA256,
};

const ALNUM: u8 = 1;
const SPACE: u8 = 2;
const FAST_LEN: usize = 2048;
const LOWER_MASK: u32 = (1 << 21) - 1;

// Dense cache for ASCII, Cyrillic and common neighbouring scripts. It is
// generated at compile time from the *same* ranges, not a second policy.
const fn fast_table() -> [u32; FAST_LEN] {
    let mut table = [0; FAST_LEN];
    let mut i = 0;
    while i < FAST_LEN {
        table[i] = i as u32;
        i += 1;
    }
    i = 0;
    while i < RANGES.len() {
        let (start, end, flags, delta) = RANGES[i];
        if start >= FAST_LEN as u32 {
            break;
        }
        let mut cp = start;
        while cp <= end && cp < FAST_LEN as u32 {
            table[cp as usize] = ((flags as u32) << 21) | ((cp as i32 + delta) as u32);
            cp += 1;
        }
        i += 1;
    }
    table
}
static FAST: [u32; FAST_LEN] = fast_table();

/// The observation must come from the same authorized source as the audited
/// snapshot. `fingerprint` is the canonical SHA256 of an independently run
/// synthetic full scalar probe, not just a claimed locale string. The A
/// migration audit and trusted source identity are still external gates.
#[derive(Clone, Copy, Debug)]
pub struct PgLexicalObservation<'a> {
    pub server_version_num: u32,
    pub server_encoding: &'a str,
    pub provider: &'a str,
    pub collate: &'a str,
    pub ctype: &'a str,
    pub collation_version: Option<&'a str>,
    pub actual_collation_version: Option<&'a str>,
    pub libc: &'a str,
    pub fingerprint: &'a str,
}

/// Recorded database metadata is distinct from the actual libc version.
/// Missing recorded version is an explicit legacy condition, never equality.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordedCollationVersion {
    Verified236,
    Missing,
}

/// A compatible, explicitly verified locale profile, not a default policy.
#[derive(Clone, Copy, Debug)]
pub struct PgLexicalProfile {
    recorded_version: RecordedCollationVersion,
}
impl PgLexicalProfile {
    pub const fn profile_id() -> &'static str {
        "pg16.14-debian12-glibc2.36-9+deb12u13-en_US.utf8-v1"
    }
    pub const fn fingerprint() -> &'static str {
        FINGERPRINT
    }
    pub const fn source_tsv_sha256() -> &'static str {
        SOURCE_TSV_SHA256
    }
    pub const fn scalar_count() -> usize {
        SCALAR_COUNT
    }
    pub fn verify(observed: PgLexicalObservation<'_>) -> Result<Self, &'static str> {
        if observed.server_version_num != 160014
            || observed.server_encoding != "UTF8"
            || observed.provider != "c"
            || observed.collate != "en_US.utf8"
            || observed.ctype != "en_US.utf8"
            || observed.actual_collation_version != Some("2.36")
            || observed.libc != "glibc 2.36-9+deb12u13"
            || observed.fingerprint != FINGERPRINT
        {
            return Err("unverified or unsupported PostgreSQL lexical locale profile");
        }
        let recorded_version = match observed.collation_version {
            Some("2.36") => RecordedCollationVersion::Verified236,
            None => RecordedCollationVersion::Missing,
            Some(_) => {
                return Err(
                    "recorded PostgreSQL collation version conflicts with verified actual version",
                );
            }
        };
        Ok(Self { recorded_version })
    }

    pub const fn recorded_collation_version(self) -> RecordedCollationVersion {
        self.recorded_version
    }

    #[inline]
    fn classify(self, c: char) -> (u8, u32) {
        let cp = c as u32;
        if cp < FAST_LEN as u32 {
            let packed = FAST[cp as usize];
            return ((packed >> 21) as u8, packed & LOWER_MASK);
        }
        let i = RANGES.partition_point(|range| range.0 <= cp);
        if i > 0 {
            let (_, end, flags, delta) = RANGES[i - 1];
            if cp <= end {
                return (flags, (cp as i32 + delta) as u32);
            }
        }
        (0, cp)
    }
    #[inline]
    pub fn is_alnum(self, c: char) -> bool {
        self.classify(c).0 & ALNUM != 0
    }
    #[inline]
    pub fn is_space(self, c: char) -> bool {
        self.classify(c).0 & SPACE != 0
    }
    #[inline]
    pub fn lower_char(self, c: char) -> char {
        char::from_u32(self.classify(c).1).expect("validated generated scalar profile")
    }
    pub fn lower(self, text: &str) -> String {
        text.chars().map(|c| self.lower_char(c)).collect()
    }
}

/// Verified extension for PG's case-insensitive escaped literal regex lane.
/// Unlike lowercase substring search, PostgreSQL's regex `allcases` adds
/// the *pattern character's* lower and upper variants, directionally.
#[cfg(feature = "search-turso")]
#[derive(Clone, Copy, Debug)]
pub struct PgWholeWordProfile {
    lexical: PgLexicalProfile,
}

#[cfg(feature = "search-turso")]
impl PgWholeWordProfile {
    pub const fn uppercase_fingerprint() -> &'static str {
        UPPER_FINGERPRINT
    }
    pub const fn uppercase_source_tsv_sha256() -> &'static str {
        UPPER_SOURCE_TSV_SHA256
    }
    pub const fn uppercase_scalar_count() -> usize {
        UPPER_SCALAR_COUNT
    }
    pub fn verify(
        observed: PgLexicalObservation<'_>,
        uppercase_fingerprint: &str,
    ) -> Result<Self, &'static str> {
        let lexical = PgLexicalProfile::verify(observed)?;
        if uppercase_fingerprint != UPPER_FINGERPRINT {
            return Err("unverified PostgreSQL regex uppercase fingerprint");
        }
        Ok(Self { lexical })
    }
    pub const fn lexical(self) -> PgLexicalProfile {
        self.lexical
    }
    pub fn upper_char(self, c: char) -> char {
        let cp = c as u32;
        let i = UPPER_RANGES.partition_point(|range| range.0 <= cp);
        if i > 0 {
            let (_, end, delta) = UPPER_RANGES[i - 1];
            if cp <= end {
                return char::from_u32((cp as i32 + delta) as u32)
                    .expect("validated generated uppercase scalar profile");
            }
        }
        c
    }
    pub fn pattern_cases(self, c: char) -> (char, char) {
        (self.lexical.lower_char(c), self.upper_char(c))
    }
    pub fn is_word(self, c: char) -> bool {
        self.lexical.is_alnum(c) || c == '_'
    }
}

/// PostgreSQL's case-insensitive escaped literal regex without word
/// boundaries. Do not substitute symmetric Unicode lowercase substring
/// matching: the pattern's directional lower/upper cases are significant.
#[cfg(all(feature = "turso-ops", feature = "search-turso"))]
pub(crate) struct PgRegexSubstringMatcher(Vec<(char, char)>);
#[cfg(all(feature = "turso-ops", feature = "search-turso"))]
impl PgRegexSubstringMatcher {
    pub(crate) fn new(profile: PgWholeWordProfile, literal: &str) -> Self {
        Self(literal.chars().map(|c| profile.pattern_cases(c)).collect())
    }

    pub(crate) fn matches(&self, chars: &[char]) -> bool {
        !self.0.is_empty()
            && chars.windows(self.0.len()).any(|window| {
                window
                    .iter()
                    .zip(&self.0)
                    .all(|(actual, (lower, upper))| actual == lower || actual == upper)
            })
    }
}

/// Exact PG semantics for the verified locale. Literal uses the SQL lower
/// mapping. WholeWord is not symmetric lowercasing: PG REG_ICASE literal
/// `allcases` adds the *pattern character's* lower/upper variants and applies
/// alnum/underscore lookarounds to original text characters.
#[cfg(feature = "search-turso")]
pub(crate) struct PgExactMatcher {
    profile: PgWholeWordProfile,
    literal: String,
    whole_word_cases: Option<Vec<(char, char)>>,
}
#[cfg(feature = "search-turso")]
impl PgExactMatcher {
    pub(crate) fn new(profile: PgWholeWordProfile, query: &str, whole_word: bool) -> Self {
        Self {
            profile,
            literal: profile.lexical().lower(query),
            whole_word_cases: whole_word
                .then(|| query.chars().map(|c| profile.pattern_cases(c)).collect()),
        }
    }
    pub(crate) fn matches(&self, text: &str) -> bool {
        let Some(cases) = &self.whole_word_cases else {
            return self.profile.lexical().lower(text).contains(&self.literal);
        };
        self.whole_word_matches(text, cases, true) != 0
    }

    /// The public PG regexp_count contract counts non-overlapping matches
    /// of its fixed escaped pattern. This is intentionally not /topword's
    /// token-window (possibly overlapping) occurrence policy.
    #[cfg(all(test, feature = "turso-ops", feature = "public-mcp"))]
    pub(crate) fn count_whole_word(&self, text: &str) -> anyhow::Result<i64> {
        let cases = self
            .whole_word_cases
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("word count requires exact WholeWord matcher"))?;
        Ok(i64::try_from(self.whole_word_matches(text, cases, false))?)
    }

    fn whole_word_matches(&self, text: &str, cases: &[(char, char)], stop_at_first: bool) -> usize {
        if cases.is_empty() {
            return 0;
        }
        let haystack = text.chars().collect::<Vec<_>>();
        let Some(last_start) = haystack.len().checked_sub(cases.len()) else {
            return 0;
        };
        let mut start = 0;
        let mut count = 0;
        while start <= last_start {
            let end = start + cases.len();
            let matches = !(start > 0 && self.profile.is_word(haystack[start - 1]))
                && !haystack.get(end).is_some_and(|c| self.profile.is_word(*c))
                && haystack[start..end]
                    .iter()
                    .zip(cases)
                    .all(|(actual, (lower, upper))| actual == lower || actual == upper);
            if matches {
                count += 1;
                if stop_at_first {
                    break;
                }
                start = end;
            } else {
                start += 1;
            }
        }
        count
    }
}

/// Test-only observation from an explicitly isolated synthetic PG source.
/// The test caller must validate the loopback fixture URL before invoking this.
#[cfg(test)]
pub(crate) struct SyntheticPgObservation {
    pub server_version_num: u32,
    pub server_encoding: String,
    pub provider: String,
    pub collate: String,
    pub ctype: String,
    pub collation_version: Option<String>,
    pub actual_collation_version: Option<String>,
    pub libc: String,
    pub fingerprint: String,
    pub uppercase_fingerprint: Option<String>,
}
#[cfg(test)]
impl SyntheticPgObservation {
    pub(crate) fn borrowed(&self) -> PgLexicalObservation<'_> {
        PgLexicalObservation {
            server_version_num: self.server_version_num,
            server_encoding: &self.server_encoding,
            provider: &self.provider,
            collate: &self.collate,
            ctype: &self.ctype,
            collation_version: self.collation_version.as_deref(),
            actual_collation_version: self.actual_collation_version.as_deref(),
            libc: &self.libc,
            fingerprint: &self.fingerprint,
        }
    }
}
#[cfg(test)]
pub(crate) async fn probe_synthetic_pg_profile(
    pool: &sqlx::PgPool,
    include_upper: bool,
) -> anyhow::Result<SyntheticPgObservation> {
    probe_isolated_pg_profile(pool, include_upper).await
}

/// Test-only pure scalar/locale probe shared by explicitly isolated synthetic
/// and restored local read-only database fixtures. No application row reads;
/// caller must independently verify its socket, identity and source provenance.
#[cfg(test)]
pub(crate) async fn probe_isolated_pg_profile(
    pool: &sqlx::PgPool,
    include_upper: bool,
) -> anyhow::Result<SyntheticPgObservation> {
    use anyhow::ensure;
    use sha2::{Digest, Sha256};
    let identity:(i32,String,String,String,String,Option<String>,Option<String>)=sqlx::query_as("select current_setting('server_version_num')::integer,current_setting('server_encoding'),datlocprovider::text,datcollate,datctype,datcollversion,pg_database_collation_actual_version(oid) from pg_database where datname=current_database()").fetch_one(pool).await?;
    let libc = std::env::var("ANATASE_TEST_PG_LIBC")?;
    let mut lower_hash = Sha256::new();
    let mut upper_hash = Sha256::new();
    let mut count = 0;
    for start in (1..=0x10FFFF_i32).step_by(8192) {
        let end = (start + 8191).min(0x10FFFF_i32);
        let rows:Vec<(i32,bool,bool,i32,i32,i32,i32)>=sqlx::query_as("select cp, scalar~'^[[:alnum:]]$',scalar~'^[[:space:]]$',ascii(lower(scalar)),char_length(lower(scalar)),case when $3 then ascii(upper(scalar)) else cp end,case when $3 then char_length(upper(scalar)) else 1 end from (select cp,chr(cp) as scalar from generate_series($1::int,$2::int) g(cp) where cp not between 55296 and 57343) s order by s.cp").bind(start).bind(end).bind(include_upper).fetch_all(pool).await?;
        for (cp, alnum, space, lower, lower_len, upper, upper_len) in rows {
            ensure!(
                lower_len == 1 && char::from_u32(lower as u32).is_some(),
                "unsupported multi-scalar PG lowercase profile"
            );
            lower_hash.update((cp as u32).to_le_bytes());
            lower_hash.update([u8::from(alnum) | (u8::from(space) << 1)]);
            lower_hash.update((lower as u32).to_le_bytes());
            if include_upper {
                ensure!(
                    upper_len == 1 && char::from_u32(upper as u32).is_some(),
                    "unsupported multi-scalar PG uppercase profile"
                );
                upper_hash.update((cp as u32).to_le_bytes());
                upper_hash.update((upper as u32).to_le_bytes());
            }
            count += 1;
        }
    }
    ensure!(
        count == PgLexicalProfile::scalar_count(),
        "incomplete synthetic PG scalar profile"
    );
    let hex = |hash: Sha256| {
        hash.finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    Ok(SyntheticPgObservation {
        server_version_num: identity.0 as u32,
        server_encoding: identity.1,
        provider: identity.2,
        collate: identity.3,
        ctype: identity.4,
        collation_version: identity.5,
        actual_collation_version: identity.6,
        libc,
        fingerprint: hex(lower_hash),
        uppercase_fingerprint: include_upper.then(|| hex(upper_hash)),
    })
}

#[cfg(test)]
pub(super) fn fixture_observation() -> PgLexicalObservation<'static> {
    PgLexicalObservation {
        server_version_num: 160014,
        server_encoding: "UTF8",
        provider: "c",
        collate: "en_US.utf8",
        ctype: "en_US.utf8",
        collation_version: Some("2.36"),
        actual_collation_version: Some("2.36"),
        libc: "glibc 2.36-9+deb12u13",
        fingerprint: FINGERPRINT,
    }
}

#[cfg(test)]
pub(crate) fn fixture_profile() -> PgLexicalProfile {
    PgLexicalProfile::verify(fixture_observation()).unwrap()
}

#[cfg(all(test, feature = "search-turso", feature = "turso-ops"))]
pub(crate) fn fixture_whole_word_profile() -> PgWholeWordProfile {
    PgWholeWordProfile::verify(
        fixture_observation(),
        PgWholeWordProfile::uppercase_fingerprint(),
    )
    .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn generated_profile_reconstructs_full_canonical_scalar_fingerprint() {
        let profile = fixture_profile();
        let mut count = 0;
        let mut hasher = Sha256::new();
        let mut previous_end = 0;
        for &(start, end, flags, delta) in RANGES {
            assert!(start > previous_end && end >= start && end <= 0x10FFFF && flags <= 3);
            assert!(flags != 0 || delta != 0);
            previous_end = end;
        }
        for cp in 1..=0x10FFFFu32 {
            let Some(c) = char::from_u32(cp) else {
                continue;
            };
            let flags = u8::from(profile.is_alnum(c)) | (u8::from(profile.is_space(c)) << 1);
            hasher.update(cp.to_le_bytes());
            hasher.update([flags]);
            hasher.update((profile.lower_char(c) as u32).to_le_bytes());
            count += 1;
        }
        assert_eq!(count, PgLexicalProfile::scalar_count());
        assert_eq!(
            hasher
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>(),
            PgLexicalProfile::fingerprint()
        );
    }

    #[cfg(feature = "search-turso")]
    #[test]
    fn uppercase_profile_reconstructs_full_fingerprint_and_directional_cases() {
        let profile = PgWholeWordProfile::verify(
            fixture_observation(),
            PgWholeWordProfile::uppercase_fingerprint(),
        )
        .unwrap();
        let mut count = 0;
        let mut hash = Sha256::new();
        let mut previous_end = 0;
        for &(start, end, delta) in UPPER_RANGES {
            assert!(start > previous_end && end >= start && end <= 0x10FFFF && delta != 0);
            previous_end = end;
        }
        for cp in 1..=0x10FFFFu32 {
            let Some(c) = char::from_u32(cp) else {
                continue;
            };
            hash.update(cp.to_le_bytes());
            hash.update((profile.upper_char(c) as u32).to_le_bytes());
            count += 1;
        }
        assert_eq!(count, PgWholeWordProfile::uppercase_scalar_count());
        assert_eq!(
            hash.finalize()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            PgWholeWordProfile::uppercase_fingerprint()
        );
        assert_eq!(profile.pattern_cases('ς'), ('ς', 'Σ'));
        assert_eq!(profile.pattern_cases('Σ'), ('σ', 'Σ'));
        assert!(PgWholeWordProfile::verify(fixture_observation(), "wrong").is_err());
    }

    #[test]
    fn profile_identity_is_not_inferred_from_locale_name() {
        let observation = PgLexicalObservation {
            server_version_num: 160014,
            server_encoding: "UTF8",
            provider: "c",
            collate: "en_US.utf8",
            ctype: "en_US.utf8",
            collation_version: Some("2.36"),
            actual_collation_version: Some("2.36"),
            libc: "glibc 2.36-9+deb12u13",
            fingerprint: FINGERPRINT,
        };
        assert_eq!(
            PgLexicalProfile::verify(observation)
                .unwrap()
                .recorded_collation_version(),
            RecordedCollationVersion::Verified236
        );
        assert_eq!(
            PgLexicalProfile::verify(PgLexicalObservation {
                collation_version: None,
                ..observation
            })
            .unwrap()
            .recorded_collation_version(),
            RecordedCollationVersion::Missing
        );
        for invalid in [
            PgLexicalObservation {
                libc: "glibc 2.40",
                ..observation
            },
            PgLexicalObservation {
                libc: "musl 1.2.5",
                server_version_num: 170006,
                collation_version: None,
                actual_collation_version: None,
                fingerprint: "8f60709a1cbf5525fb766b5af8b7e2d76e182afc77438df182c2937caa388ba5",
                ..observation
            },
            PgLexicalObservation {
                collation_version: None,
                fingerprint: "wrong",
                ..observation
            },
            PgLexicalObservation {
                provider: "i",
                ..observation
            },
            PgLexicalObservation {
                server_version_num: 160015,
                ..observation
            },
            PgLexicalObservation {
                ctype: "C",
                ..observation
            },
            PgLexicalObservation {
                collation_version: Some("changed"),
                ..observation
            },
            PgLexicalObservation {
                actual_collation_version: None,
                ..observation
            },
            PgLexicalObservation {
                actual_collation_version: Some("2.37"),
                ..observation
            },
            PgLexicalObservation {
                collation_version: None,
                actual_collation_version: None,
                ..observation
            },
            PgLexicalObservation {
                fingerprint: "wrong",
                ..observation
            },
        ] {
            assert!(PgLexicalProfile::verify(invalid).is_err());
        }
    }
}
