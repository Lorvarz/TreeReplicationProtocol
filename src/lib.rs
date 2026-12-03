pub mod cli;
pub mod client;
mod leaf;
pub mod protocol;
pub mod replica;
pub mod server;
pub mod split;
pub mod topology;
pub mod wire;

pub fn emit(value: &serde_json::Value) -> std::io::Result<()> {
    use std::io::{self, Write};
    let mut out = io::stdout().lock();
    writeln!(out, "{value}")?;
    out.flush()
}
