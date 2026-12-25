//! Local Cursed controller metadata command. Does not stop/start any owner,
//! access PostgreSQL/Turso, publish a deployment or grant application authority.
#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("Control consumption requires a local Unix filesystem.");
    std::process::ExitCode::FAILURE
}

#[cfg(unix)]
#[path = "../db/private_owner_lock.rs"]
pub(crate) mod private_owner_lock;
#[cfg(unix)]
mod db {
    pub(crate) use super::private_owner_lock;
}
#[cfg(unix)]
#[path = "../features/search_turso/witness_contract.rs"]
pub(crate) mod witness_contract;
#[cfg(unix)]
#[path = "../features/search_turso/witness_control_consume.rs"]
mod witness_control_consume;
#[cfg(unix)]
#[path = "../features/search_turso/witness_control_read.rs"]
pub(crate) mod witness_control_read;
#[cfg(unix)]
#[path = "../features/search_turso/witness_control_record.rs"]
mod witness_control_record;

// Keep module-owned test imports identical to the app namespace. The
// runtime binary includes the same source modules, not copied algorithms.
#[cfg(all(unix, test))]
mod features {
    pub(crate) mod search_turso {
        pub(crate) use crate::witness_contract;
    }
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    witness_control_consume::run(std::env::args_os().skip(1))
}
