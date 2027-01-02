//! Authored shared lexical schema literals. No activation or writer.
pub(super) const COUNTS_DDL: &str = "CREATE TABLE native_personal_word_counts(chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,word TEXT NOT NULL,occurrences INTEGER NOT NULL CHECK(typeof(occurrences)='integer' AND occurrences>0),messages INTEGER NOT NULL CHECK(typeof(messages)='integer' AND messages>0 AND messages<=occurrences),personal_eligible INTEGER NOT NULL CHECK(typeof(personal_eligible)='integer' AND personal_eligible IN(0,1)),PRIMARY KEY(chat_id,user_id,word))";
pub(super) const RANK_DDL: &str = "CREATE INDEX native_personal_word_rank ON native_personal_word_counts(chat_id,user_id,personal_eligible,occurrences DESC,word)";
pub(super) const TOKEN_DDL: &str =
    "CREATE INDEX native_personal_word_token ON native_personal_word_counts(chat_id,word,user_id)";
