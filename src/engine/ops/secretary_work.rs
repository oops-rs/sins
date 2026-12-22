use super::{ApiFailure, Context, Person};
use crate::SenatorName;
use crate::api::Secretaries;
pub use crate::engine::hub::personal_api::{
    dispatch, issue_grant, issue_tenure_grant, list_grants, revoke_grant,
};
use crate::secretary_work::{
    SecretaryReminder, SecretaryWorkOp, SecretaryWorkReply, SecretaryWorkRequest,
    SecretaryWorkUpdate, SetSecretarySession,
};

use crate::engine::hub::SecretaryWorkError;

impl From<SecretaryWorkError> for ApiFailure {
    fn from(error: SecretaryWorkError) -> Self {
        match error {
            SecretaryWorkError::Forbidden(message) => Self::forbidden(message),
            SecretaryWorkError::Conflict(message) => Self::conflict(message),
            SecretaryWorkError::Hub(error) => error.into(),
        }
    }
}

pub async fn put_session(
    state: Context,
    person: Person,
    path: Result<String, ApiFailure>,
    body: Result<SetSecretarySession, ApiFailure>,
) -> Result<Secretaries, ApiFailure> {
    person.check(&state)?;
    let raw = path?;
    let principal = raw
        .parse::<SenatorName>()
        .map_err(|error| ApiFailure::bad_request(error.to_string()))?;
    Ok(state
        .hub
        .set_secretary_session(&person.0, principal, body?)
        .await?)
}
pub async fn work(
    state: Context,
    person: Person,
    body: Result<SecretaryWorkRequest, ApiFailure>,
) -> Result<SecretaryWorkReply, ApiFailure> {
    person.check(&state)?;
    let mut request = body?;
    if let SecretaryWorkOp::Change { update, .. } = &mut request.operation {
        let to = match update {
            SecretaryWorkUpdate::Assign { to } => Some(to),
            SecretaryWorkUpdate::Handoff { to, .. } => to.as_mut(),
            _ => None,
        };
        if let Some(to) = to {
            *to = state.hub.primary_name(to, None).await?;
        }
    }
    Ok(state.hub.secretary_work(&person.0, request).await?)
}
pub async fn reminders(
    state: Context,
    person: Person,
    body: Result<Vec<SenatorName>, ApiFailure>,
) -> Result<Vec<SecretaryReminder>, ApiFailure> {
    person.check(&state)?;
    Ok(state.hub.secretary_reminders(&person.0, body?).await?)
}
pub async fn ack_reminder(
    state: Context,
    person: Person,
    body: Result<SecretaryReminder, ApiFailure>,
) -> Result<(), ApiFailure> {
    person.check(&state)?;
    state.hub.ack_secretary_reminder(&person.0, body?).await?;
    Ok(())
}
