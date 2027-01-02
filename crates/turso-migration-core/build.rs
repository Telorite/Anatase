// The library target lives outside this package. Cargo may otherwise reuse
// stale metadata from a different checkout even when that shared source changed.
// Paths are relative to the build script package root (Cargo sets its cwd).
// Keep the external literal include/path inputs below in sync with shared_lib.
// All inputs are tracked source/schema/test fixture files, not runtime data.
fn main() {
    for path in [
        "build.rs",
        "Cargo.toml",
        "../../tools/turso-migration/src",
        "../../migrations/20260716100000_profile_identity_observations.sql",
        "../../migrations/20261128140000_mcp_identity_observation_public_id.sql",
        "../../src/features/memory/embedding.rs",
        "../../src/features/search_turso/gemma_vector.rs",
        "../../src/features/stats/native_topword_page_batch.sql",
        "../../src/features/stats/native_topword_pages.sql",
        "../../src/features/stats/native_topword_schema.sql",
        "../../tools/turso-migration/real-schema/ask-storage-source-contract.json",
        "../../tools/turso-migration/real-schema/ask_storage_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/audit_action_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/avatar_storage_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/combined-qr-gemma2-source-contract.json",
        "../../tools/turso-migration/real-schema/combined-url-source-contract.json",
        "../../tools/turso-migration/real-schema/combined_ask_delivery_v2_native.sql",
        "../../tools/turso-migration/real-schema/combined_ask_dispatch_native.sql",
        "../../tools/turso-migration/real-schema/combined_decision_avatar_review_additional_native.sql",
        "../../tools/turso-migration/real-schema/combined_qr_gemma2_additional_native.sql",
        "../../tools/turso-migration/real-schema/combined_url_additional_native.sql",
        "../../tools/turso-migration/real-schema/composite_v2_native.sql",
        "../../tools/turso-migration/real-schema/composite_voice_v3_native.sql",
        "../../tools/turso-migration/real-schema/core_identity_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/derived_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/gemma2_v2_selected_native.sql",
        "../../tools/turso-migration/real-schema/gemma2_v2_unified_native.sql",
        "../../tools/turso-migration/real-schema/manual_moderation_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/moderation-reports-source-contract.json",
        "../../tools/turso-migration/real-schema/moderation_reports_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/moderation_reports_v2_native.sql",
        "../../tools/turso-migration/real-schema/research_storage_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/spam_label_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/unified-source-contract.json",
        "../../tools/turso-migration/real-schema/unified-source-topology.json",
        "../../tools/turso-migration/real-schema/unified_snapshot_native.sql",
        "../../tools/turso-migration/real-schema/voice_v2_snapshot_native.sql",
    ] {
        println!("cargo:rerun-if-changed={path}");
    }
}
