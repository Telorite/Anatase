//! MCP transport adapters.
//!
//! Protocol lifecycle and listener setup live here; `features::chat_read_api`
//! remains transport-neutral.

pub mod bootstrap;
#[cfg(feature = "public-mcp")]
pub mod rmcp_http;
#[cfg(feature = "public-mcp")]
pub mod rmcp_stdio;
pub mod server;
pub mod tools;
