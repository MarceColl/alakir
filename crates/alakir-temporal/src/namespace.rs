//! Pure sans-IO `_temporal/Namespace/{ns}` Durable Object state machine.

use std::collections::BTreeMap;

use alakir_sdk::{Cmd, HttpRequest, HttpResponse};
use prost::Message;
use serde::{Deserialize, Serialize};

use crate::protocol::{TemporalError, TemporalReply, deterministic_run_id};
use crate::wire;

const DEFAULT_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NamespaceState {
    pub registered: bool,
    pub name: String,
    pub id: String,
    pub description: String,
    pub owner_email: String,
    pub retention_ms: u64,
    pub data: BTreeMap<String, String>,
    pub created_at_ms: u64,
}

impl NamespaceState {
    pub fn handle_http(&mut self, req: HttpRequest, now_ms: u64) -> Vec<Cmd> {
        let resp = match req.path.as_str() {
            "/register" => self.handle_register(&req.body, now_ms),
            "/describe" => self.handle_describe(&req.body),
            _ => TemporalReply::err(TemporalError::invalid_argument(format!(
                "unknown namespace path: {}",
                req.path
            ))),
        };
        vec![Cmd::reply_http(req.id, resp)]
    }

    pub fn handle_view(&self, _req: HttpRequest) -> HttpResponse {
        HttpResponse::json(200, self)
    }

    fn handle_register(&mut self, body: &[u8], now_ms: u64) -> HttpResponse {
        let Ok(req) = wire::RegisterNamespaceRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid RegisterNamespaceRequest protobuf",
            ));
        };
        if req.namespace.is_empty() {
            return TemporalReply::err(TemporalError::invalid_argument(
                "namespace name is required",
            ));
        }
        if self.registered {
            return TemporalReply::err(TemporalError::namespace_already_exists(&req.namespace));
        }
        self.registered = true;
        self.name = req.namespace.clone();
        self.id = deterministic_run_id("_ns", &req.namespace, 1, now_ms);
        self.description = req.description;
        self.owner_email = req.owner_email;
        self.retention_ms = wire::duration_to_ms(req.workflow_execution_retention_period.as_ref())
            .filter(|&ms| ms > 0)
            .unwrap_or(DEFAULT_RETENTION_MS);
        self.data = req.data;
        self.created_at_ms = now_ms;
        TemporalReply::ok_proto(&wire::RegisterNamespaceResponse {})
    }

    fn handle_describe(&self, body: &[u8]) -> HttpResponse {
        let Ok(req) = wire::DescribeNamespaceRequest::decode(body) else {
            return TemporalReply::err(TemporalError::invalid_argument(
                "invalid DescribeNamespaceRequest protobuf",
            ));
        };
        if !self.registered {
            return TemporalReply::err(TemporalError::namespace_not_found(&req.namespace));
        }
        let resp = wire::DescribeNamespaceResponse {
            namespace_info: Some(wire::NamespaceInfo {
                name: self.name.clone(),
                state: wire::namespace_state::REGISTERED,
                description: self.description.clone(),
                owner_email: self.owner_email.clone(),
                data: self.data.clone(),
                id: self.id.clone(),
                supports_schedules: true,
            }),
            config: Some(wire::NamespaceConfig {
                workflow_execution_retention_ttl: Some(wire::ms_to_duration(self.retention_ms)),
            }),
        };
        TemporalReply::ok_proto(&resp)
    }
}
