//! Connection-scoped account facts from real agent replies: which sign-in
//! methods and providers exist, and what that rules out. Requests the agent did
//! not advertise pass through to it. No credential, header or account detail is
//! kept, and no sign-in state is inferred.
use agent_client_protocol::v2::schema::{
    AgentNotification, AgentResponse, AuthMethod, AuthMethodId, ClientRequest, Error, LlmProtocol,
    ProviderId, QuotaPool,
};
use std::collections::HashSet;

#[derive(Default)]
pub(super) struct Account {
    /// Whether the agent advertised `auth.status`; unknown before `initialize`.
    status: Option<bool>,
    quota: bool,
    /// Advertised methods, and whether `auth/login` may name each.
    methods: Vec<(AuthMethodId, bool)>,
    /// The last `providers/list`, until something may have changed it.
    providers: Option<Vec<Provider>>,
}

struct Provider {
    id: ProviderId,
    supported: Vec<LlmProtocol>,
    required: bool,
}

impl Account {
    /// Refuse a request that the agent's own advertisement or listing rules out.
    pub(super) fn request(&mut self, req: &ClientRequest) -> Result<(), Error> {
        match req {
            ClientRequest::LoginAuthRequest(r)
                if !self.methods.is_empty()
                    && !self
                        .methods
                        .iter()
                        .any(|(id, login)| *login && *id == r.method_id) =>
            {
                Err(invalid("methodId is not an advertised auth/login method"))
            }
            ClientRequest::SetProviderRequest(r) => match &self.providers {
                Some(listed) => match listed.iter().find(|p| p.id == r.provider_id) {
                    None => Err(invalid("Unknown providerId")),
                    Some(p) if !p.supported.contains(&r.api_type) => {
                        Err(invalid("apiType is not supported by this provider"))
                    }
                    Some(_) => Ok(()),
                },
                None => Ok(()),
            },
            // Disabling an unlisted provider is left to the agent: it is idempotent.
            ClientRequest::DisableProviderRequest(r)
                if self
                    .providers
                    .iter()
                    .flatten()
                    .any(|p| p.required && p.id == r.provider_id) =>
            {
                Err(invalid("A required provider cannot be disabled"))
            }
            _ => Ok(()),
        }
    }

    /// Whether to deliver an unsolicited notification.
    pub(super) fn event(&mut self, note: &AgentNotification) -> bool {
        match note {
            AgentNotification::AuthStatusUpdateNotification(_) => {
                if self.status == Some(false) {
                    return false;
                }
                // Other accounts may mean other providers.
                self.providers = None;
                true
            }
            AgentNotification::QuotaStatusUpdateNotification(n) => {
                self.quota && quota(&n.pools).is_ok()
            }
            _ => true,
        }
    }

    /// Learn from a successful reply to `req`. An error replaces that reply.
    pub(super) fn success(
        &mut self,
        req: &ClientRequest,
        res: &AgentResponse,
    ) -> Result<(), Error> {
        match (req, res) {
            (ClientRequest::InitializeRequest(_), AgentResponse::InitializeResponse(r)) => {
                *self = Self {
                    quota: r.capabilities.quota.is_some(),
                    status: Some(
                        r.capabilities
                            .auth
                            .as_ref()
                            .is_some_and(|a| a.status.is_some()),
                    ),
                    // A client runs a terminal method itself; it never names it here.
                    methods: r
                        .auth_methods
                        .iter()
                        .map(|m| (m.method_id().clone(), !matches!(m, AuthMethod::Terminal(_))))
                        .collect(),
                    providers: None,
                };
            }
            (ClientRequest::LoginAuthRequest(_) | ClientRequest::LogoutAuthRequest(_), _) => {
                self.providers = None;
            }
            (ClientRequest::ListProvidersRequest(_), AgentResponse::ListProvidersResponse(r)) => {
                self.providers = None;
                let mut ids = HashSet::new();
                if !r.providers.iter().all(|p| ids.insert(&p.provider_id)) {
                    return Err(broken("providers/list repeated a providerId"));
                }
                self.providers = Some(
                    r.providers
                        .iter()
                        .map(|p| Provider {
                            id: p.provider_id.clone(),
                            supported: p.supported.clone(),
                            required: p.required,
                        })
                        .collect(),
                );
            }
            (ClientRequest::QuotaStatusRequest(_), AgentResponse::QuotaStatusResponse(r)) => {
                quota(&r.pools)?;
            }
            _ => {}
        }
        Ok(())
    }
}

fn invalid(why: &str) -> Error {
    Error::invalid_params().data(why)
}

fn broken(why: &str) -> Error {
    Error::internal_error().data(why)
}

/// A quota snapshot replaces the client's whole copy, so its keys must be usable.
fn quota(pools: &[QuotaPool]) -> Result<(), Error> {
    let mut ids = HashSet::new();
    for pool in pools {
        let mut meters = HashSet::new();
        if !ids.insert(&pool.pool_id)
            || !pool.meters.iter().all(|m| {
                meters.insert(&m.meter_id) && !m.used_percent.is_some_and(|used| used < 0.0)
            })
        {
            return Err(broken("Invalid quota snapshot"));
        }
    }
    Ok(())
}
