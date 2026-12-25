//! Local prepared-only staging entry. No runtime owner or polling.
#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("Actual preparation requires a local Unix filesystem.");
    std::process::ExitCode::FAILURE
}

#[cfg(unix)]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    use std::{ffi::OsStr, path::Path, process::ExitCode};
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [command, request_flag, request, pin_flag, pin] = args.as_slice() else {
        eprintln!("Actual preparation requires an explicit request and independent pin.");
        return ExitCode::FAILURE;
    };
    if (command != OsStr::new("prepare-genesis")
        && command != OsStr::new("inspect-genesis")
        && command != OsStr::new("index-genesis")
        && command != OsStr::new("admit-genesis")
        && command != OsStr::new("verify-owner-genesis")
        && command != OsStr::new("mock-runtime-admit-genesis")
        && command != OsStr::new("mock-runtime-plain-genesis")
        && command != OsStr::new("mock-runtime-plain-final-genesis"))
        || request_flag != OsStr::new("--request")
        || pin_flag != OsStr::new("--approved-sha256")
    {
        return ExitCode::FAILURE;
    }
    let Some(pin) = pin.to_str() else {
        return ExitCode::FAILURE;
    };
    if command == OsStr::new("inspect-genesis") {
        return match tg_ai_bot_teloxide::db::inspect_initial_context_from_file(
            Path::new(request),
            pin,
        )
        .await
        {
            Ok(digests) => {
                println!("{digests}");
                ExitCode::SUCCESS
            }
            Err(_) => {
                eprintln!("Initial context inspection refused.");
                ExitCode::FAILURE
            }
        };
    }
    if command == OsStr::new("index-genesis") {
        return match tg_ai_bot_teloxide::db::build_prepared_index_from_file(Path::new(request), pin)
            .await
        {
            Ok(sha) => {
                println!("offline_index_not_admitted_sha256={sha}");
                ExitCode::SUCCESS
            }
            Err(_) => {
                eprintln!(
                    "Offline index build refused or indeterminate; independently reconcile before retry."
                );
                ExitCode::FAILURE
            }
        };
    }
    if command == OsStr::new("mock-runtime-plain-final-genesis") {
        return match tg_ai_bot_teloxide::db::mock_runtime_plain_final_from_file(
            Path::new(request),
            pin,
        )
        .await
        {
            Ok(sha) => {
                println!("mock_plain_effect_local_final_sha256={sha}");
                ExitCode::SUCCESS
            }
            Err(stage) => {
                eprintln!(
                    "Synthetic local final effect refused or indeterminate at {stage}; independently reconcile before retry."
                );
                ExitCode::FAILURE
            }
        };
    }
    if command == OsStr::new("mock-runtime-plain-genesis") {
        return match tg_ai_bot_teloxide::db::mock_runtime_plain_from_file(Path::new(request), pin)
            .await
        {
            Ok(sha) => {
                println!("mock_plain_effect_not_acked_sha256={sha}");
                ExitCode::SUCCESS
            }
            Err(stage) => {
                // The exact synthetic entry sanitizes this to a fixed enum
                // label; never print any underlying provider/SQL error.
                eprintln!(
                    "Synthetic observed plain effect refused or indeterminate at {stage}; independently reconcile before retry."
                );
                ExitCode::FAILURE
            }
        };
    }
    if command == OsStr::new("mock-runtime-admit-genesis") {
        return match tg_ai_bot_teloxide::db::mock_runtime_admit_from_file(Path::new(request), pin)
            .await
        {
            Ok(sha) => {
                println!("mock_runtime_gate_verified_not_serving_sha256={sha}");
                ExitCode::SUCCESS
            }
            Err(_) => {
                eprintln!(
                    "Mock runtime admission refused or indeterminate; independently reconcile before retry."
                );
                ExitCode::FAILURE
            }
        };
    }
    if command == OsStr::new("verify-owner-genesis") {
        return match tg_ai_bot_teloxide::db::verify_initialized_owner_from_file(
            Path::new(request),
            pin,
        )
        .await
        {
            Ok(sha) => {
                println!("owner_verified_not_admitted_sha256={sha}");
                ExitCode::SUCCESS
            }
            Err(_) => {
                eprintln!("Initialized owner verification refused.");
                ExitCode::FAILURE
            }
        };
    }
    if command == OsStr::new("admit-genesis") {
        return match tg_ai_bot_teloxide::db::admit_prepared_genesis_from_file(
            Path::new(request),
            pin,
        )
        .await
        {
            Ok(sha) => {
                println!("owner_initialized_not_serving_sha256={sha}");
                ExitCode::SUCCESS
            }
            Err(_) => {
                eprintln!(
                    "Owner initialization refused or indeterminate; independently reconcile before retry."
                );
                ExitCode::FAILURE
            }
        };
    }
    match tg_ai_bot_teloxide::db::prepare_consumed_initial_from_file(Path::new(request), pin).await
    {
        Ok(sha) => {
            println!("prepared_not_admitted_sha256={sha}");
            ExitCode::SUCCESS
        }
        Err(_) => {
            eprintln!(
                "Actual preparation refused or indeterminate; independently reconcile before retry."
            );
            ExitCode::FAILURE
        }
    }
}
