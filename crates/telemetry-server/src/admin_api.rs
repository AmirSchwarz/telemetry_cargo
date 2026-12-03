use crate::{
    apps::ManagedAppConfig,
    credentials::{CredentialError, CredentialManager, IssuedCredential},
    machine_auth::{AdminApiGrant, AdminApiKey},
};
use axum::{
    body::Bytes,
    extract::{
        rejection::{BytesRejection, JsonRejection, PathRejection, QueryRejection},
        DefaultBodyLimit, Path, Query, Request, State,
    },
    http::{header, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get},
    Extension, Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Semaphore;

const MAX_BODY_BYTES: usize = 256 * 1024;
const MAX_OPERATIONS: usize = 4;

struct AdminApi {
    key: AdminApiKey,
    credentials: CredentialManager,
    slots: Arc<Semaphore>,
}

impl AdminApi {
    async fn run<T, F>(&self, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(CredentialManager) -> Result<T, CredentialError> + Send + 'static,
    {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ApiError::UNAVAILABLE)?;
        let credentials = self.credentials.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            operation(credentials)
        })
        .await
        .map_err(|_| ApiError::UNAVAILABLE)?
        .map_err(ApiError::from)
    }
}

pub(crate) fn routes(key: AdminApiKey, credentials: CredentialManager) -> Router {
    let api = Arc::new(AdminApi {
        key,
        credentials,
        slots: Arc::new(Semaphore::new(MAX_OPERATIONS)),
    });
    Router::new()
        .route("/admin/api/v1/apps", get(apps).post(register))
        .route(
            "/admin/api/v1/apps/{app_id}/tokens",
            get(tokens).post(issue),
        )
        .route("/admin/api/v1/apps/{app_id}/tokens/{id}", delete(revoke))
        .route("/admin/api/v1/openapi.json", get(openapi))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .route_layer(middleware::from_fn_with_state(api.clone(), authorize))
        .layer(middleware::map_response(no_store))
        .with_state(api)
}

async fn authorize(
    State(api): State<Arc<AdminApi>>,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let grant = api
        .key
        .authorize(request.headers())
        .ok_or(ApiError::UNAUTHORIZED)?;
    request.extensions_mut().insert(Arc::new(grant));
    Ok(next.run(request).await)
}

async fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

async fn apps(State(api): State<Arc<AdminApi>>) -> Result<Json<Value>, ApiError> {
    let apps = api.run(|credentials| credentials.app_ids()).await?;
    Ok(Json(json!({"apps": apps})))
}

async fn register(
    State(api): State<Arc<AdminApi>>,
    Extension(grant): Extension<Arc<AdminApiGrant>>,
    body: Result<Json<ManagedAppConfig>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(config) = body.map_err(|error| ApiError::body(error.status()))?;
    let app_id = config.id.clone();
    let issued = api
        .run(move |credentials| credentials.register_app(&grant, config))
        .await?;
    Ok(issued_response(&app_id, issued))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    #[serde(default)]
    after: i64,
}

async fn tokens(
    State(api): State<Arc<AdminApi>>,
    Extension(grant): Extension<Arc<AdminApiGrant>>,
    path: Result<Path<String>, PathRejection>,
    query: Result<Query<Cursor>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Path(app_id) = path.map_err(|_| ApiError::INVALID_REQUEST)?;
    let Query(Cursor { after }) = query.map_err(|_| ApiError::INVALID_REQUEST)?;
    if after < 0 {
        return Err(ApiError::INVALID_REQUEST);
    }
    let page = api
        .run(move |credentials| credentials.list_ingestion(&grant, &app_id, after))
        .await?;
    let tokens: Vec<_> = page
        .records
        .into_iter()
        .map(|record| {
            json!({
                "id": record.id,
                "app_id": record.app_id,
                "role": record.role.label(),
                "state": record.state.label(),
            })
        })
        .collect();
    Ok(Json(
        json!({"tokens": tokens, "next_after": page.next_after}),
    ))
}

async fn issue(
    State(api): State<Arc<AdminApi>>,
    Extension(grant): Extension<Arc<AdminApiGrant>>,
    path: Result<Path<String>, PathRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Path(app_id) = path.map_err(|_| ApiError::INVALID_REQUEST)?;
    if !body
        .map_err(|error| ApiError::body(error.status()))?
        .is_empty()
    {
        return Err(ApiError::INVALID_REQUEST);
    }
    let scope = app_id.clone();
    let issued = api
        .run(move |credentials| credentials.issue_ingestion(&grant, &scope))
        .await?;
    Ok(issued_response(&app_id, issued))
}

fn issued_response(app_id: &str, issued: IssuedCredential) -> (StatusCode, Json<Value>) {
    (
        StatusCode::CREATED,
        Json(json!({"app_id": app_id, "id": issued.id, "token": issued.plaintext})),
    )
}

async fn revoke(
    State(api): State<Arc<AdminApi>>,
    Extension(grant): Extension<Arc<AdminApiGrant>>,
    path: Result<Path<(String, i64)>, PathRejection>,
) -> Result<StatusCode, ApiError> {
    let Path((app_id, id)) = path.map_err(|_| ApiError::INVALID_REQUEST)?;
    if id <= 0 {
        return Err(ApiError::INVALID_REQUEST);
    }
    api.run(move |credentials| credentials.revoke_ingestion(&grant, &app_id, id))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn openapi() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/json")],
        include_str!("../../../schemas/admin-api-v1.openapi.json"),
    )
}

struct ApiError {
    status: StatusCode,
    code: &'static str,
}

impl ApiError {
    const UNAUTHORIZED: Self = Self::new(StatusCode::UNAUTHORIZED, "unauthorized");
    const UNAVAILABLE: Self = Self::new(StatusCode::SERVICE_UNAVAILABLE, "unavailable");
    const INVALID_REQUEST: Self = Self::new(StatusCode::BAD_REQUEST, "invalid_request");

    const fn new(status: StatusCode, code: &'static str) -> Self {
        Self { status, code }
    }

    fn body(status: StatusCode) -> Self {
        match status {
            StatusCode::PAYLOAD_TOO_LARGE => Self::new(status, "body_too_large"),
            StatusCode::UNSUPPORTED_MEDIA_TYPE => Self::new(status, "unsupported_media_type"),
            _ => Self::INVALID_REQUEST,
        }
    }
}

impl From<CredentialError> for ApiError {
    fn from(error: CredentialError) -> Self {
        match error {
            CredentialError::Busy | CredentialError::Store => Self::UNAVAILABLE,
            CredentialError::InvalidConfiguration => Self::INVALID_REQUEST,
            CredentialError::AppExists => Self::new(StatusCode::CONFLICT, "app_exists"),
            CredentialError::Capacity => Self::new(StatusCode::CONFLICT, "capacity"),
            CredentialError::DigestConflict => Self::new(StatusCode::CONFLICT, "digest_conflict"),
            CredentialError::UnknownApp => Self::new(StatusCode::NOT_FOUND, "unknown_app"),
            CredentialError::UnknownToken => Self::new(StatusCode::NOT_FOUND, "unknown_token"),
            CredentialError::Unauthenticated => Self::UNAUTHORIZED,
            CredentialError::InvalidCsrf => Self::new(StatusCode::FORBIDDEN, "forbidden"),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (self.status, Json(json!({"error": self.code}))).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}
