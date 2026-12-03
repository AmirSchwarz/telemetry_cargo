# Admin REST API

The admin API registers apps and manages their upload credentials. It is
disabled by default. A registered app becomes available on the running
server after its definition and first upload token commit together. Managed
app definitions and credential hashes are backed up with the journal database.
To start an empty shard for REST provisioning, omit the static app
configuration and enable the admin API.

## Set up an admin API credential

Run this on the server or another trusted operator machine.

```sh
telemetry-server generate-admin-api-token
```

Save the value after `hash=` in an operator-managed file and point
`TELEMETRY_ADMIN_API_HASH_FILE` at that file. Start or restart the server to
load it. Give the automation runner the value after `token=` through its
secret store. The runner injects `Authorization: Bearer <admin token>` in
HTTP requests. Keep the bearer out of prompts and transcripts. The HTML
admin interface has its own enable flag and login. Upload and analyst
credentials have their own scopes.

Keep the public proxy's `/admin/` block in place. Route the API through a
restricted HTTPS hostname that forwards the Authorization header. In
split mode, point this proxy to the dedicated admin listener, which
defaults to `127.0.0.1:4320`. Use the admin hostname for browser admin
as well. Disable caching and request and response body logging for the
control endpoint. [Separate listener ports](deployment.md#separate-listener-ports)
Replacing the hash file and restarting the server rotates the admin API key.
Removing the setting disables the admin API. When importing the OpenAPI
document into a tool that needs an absolute server URL, set its server URL
to the restricted HTTPS base followed by `/admin/api/v1`. [Deployment](deployment.md)

## Provision an app

Send `POST /admin/api/v1/apps` with `Content-Type: application/json`
and the app's registered vocabulary.

```json
{
  "id": "example.app",
  "requests_per_second": 20,
  "vocabulary": {
    "releases": ["1.0.0"],
    "platforms": ["linux"],
    "sdk_versions": ["0.1.0"],
    "properties": {"error": {"code": ["import.failed"]}},
    "metrics": ["documents.imported"],
    "spans": ["document.ocr"]
  }
}
```

HTTP 201 returns `app_id`, the credential `id`, and the one-time upload
`token`. Put `app_id` and the upload token in the SDK's `app_id` and
`ingestion_token` settings, together with the app version and public base
HTTPS URL for this shard. Collection follows the SDK's consent controls.
The server validates app identifiers, rate limits, and vocabulary against
the same rules used for file-based registration and reserves the path
segments `.` and `..`. Newly managed apps inherit
the server's global retention and heartbeat settings.

| Method and path | Result |
|---|---|
| `GET /admin/api/v1/apps` | Lists registered app IDs. |
| `GET /admin/api/v1/apps/{app_id}/tokens?after=0` | Lists upload key IDs and status. Follow `next_after` for more. |
| `POST /admin/api/v1/apps/{app_id}/tokens` | Issues a new upload key. Send an empty body. |
| `DELETE /admin/api/v1/apps/{app_id}/tokens/{id}` | Revokes the specified upload key for that app. |
| `GET /admin/api/v1/openapi.json` | Returns the authenticated OpenAPI description for an agent tool. |

When rotating an app key, deploy and test the new key before revoking the
old one. A timed-out POST may have succeeded. Check the app or token list
before retrying, and use the credential ID to revoke an extra issuance.
The token list exposes metadata only. The API sets `Cache-Control` to
`private, no-store` on all responses.
