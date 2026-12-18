//! Explicit opt-in for trusted daemon assembly.
/// Start a new engine and grant service authority once to its trusted owner.
/// A caller holding only a request context can never obtain this capability.
pub async fn launch<E, T>(
    builder: super::ServerBuilder,
    grant: super::Administration,
    local: Option<crate::Name>,
    managed: std::collections::BTreeSet<crate::Name>,
    check_epoch: impl FnOnce(&str) -> Result<E, super::ServerError>,
    bind: impl Future<Output = Result<T, super::ServerError>>,
) -> Result<(super::host::Hosted<E, T>, std::sync::Arc<super::Admin>), super::ServerError> {
    let hosted = super::host::launch(builder, local, managed, check_epoch, bind).await?;
    let admin = std::sync::Arc::new(super::Admin::issue(&hosted.requests, grant));
    Ok((hosted, admin))
}
