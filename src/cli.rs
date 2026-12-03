use crate::{
    emit,
    topology::{Topology, valid_id},
};
use serde_json::json;
use std::{env, net::SocketAddr};

pub struct Args {
    pub config: String,
    pub id: String,
    pub root: Option<String>,
    pub leaves: Vec<String>,
    pub callback: SocketAddr,
    pub join: Option<SocketAddr>,
}

impl Args {
    pub fn parse(client: bool) -> Result<Option<Self>, String> {
        let mut args = env::args().skip(1).peekable();
        if args.peek().is_some_and(|v| v == "--help" || v == "-h") {
            if client {
                println!(
                    "tree-client --config <file> --id <client-id> [--root <node-id|ip:port>] [--leaf <node-id>]... [--callback <ip:port>]"
                );
            } else {
                println!("tree-server --config <file> --id <node-id> [--join <ip:port>]");
            }
            return Ok(None);
        }
        let (mut config, mut id, mut root, mut callback) = (None, None, None, None);
        let mut join = None;
        let mut leaves = Vec::new();
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for {flag}"))?;
            match flag.as_str() {
                "--config" if config.is_none() => config = Some(value),
                "--id" if id.is_none() => id = Some(value),
                "--root" if client && root.is_none() => root = Some(value),
                "--leaf" if client => leaves.push(value),
                "--callback" if client && callback.is_none() => {
                    callback = Some(value.parse().map_err(|_| "invalid callback address")?);
                }
                "--join" if !client && join.is_none() => {
                    join = Some(value.parse().map_err(|_| "invalid join address")?);
                }
                _ => return Err(format!("unexpected or duplicate option: {flag}")),
            }
        }
        let id = id.ok_or("--id required")?;
        if !valid_id(&id) {
            return Err("invalid id".into());
        }
        Ok(Some(Self {
            config: config.ok_or("--config required")?,
            id,
            root,
            leaves,
            callback: callback.unwrap_or_else(|| "127.0.0.1:0".parse().unwrap()),
            join,
        }))
    }

    pub fn topology(&self) -> Result<Topology, String> {
        Topology::load(&self.config)
    }
}

pub fn ready(id: &str, addr: SocketAddr) -> std::io::Result<()> {
    emit(&json!({"event":"ready","id":id,"addr":addr}))
}

pub fn error(code: &str, message: &str) -> serde_json::Value {
    json!({"event":"error","code":code,"message":message})
}
