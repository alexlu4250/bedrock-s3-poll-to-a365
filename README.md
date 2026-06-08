# bedrock-s3-poll-to-a365

Azure Functions (Python v2) **timer trigger** that periodically lists
Bedrock Agent trace files in an S3 bucket and POSTs each new object to
the Azure Function `/api/transform` endpoint, which converts it to OTLP
and forwards to Agent 365 Observability.

```
   ┌───── every N minutes (default 5) ─────┐
   ▼                                       │
Timer trigger  ──▶  list_objects_v2 (boto3)  ──▶  for each new key:
                                                    GetObject
                                                    POST bytes → /api/transform
                                                                       │
                                                                       ▼
                                                                 A365 /traces
```

Use this project when you **cannot** install a Lambda in the customer's
AWS account (i.e. push mode is unavailable). It owns its own state, so
the same object is not re-shipped on re-run.

## Expected S3 key layout

```
s3://<bucket>/agent_id=<id>/version=<ver>/year=YYYY/month=MM/day=DD/<file>.json[l]
```

`agent_id` and `version` are extracted from the key and forwarded to
the transform endpoint. Map `agent_id` → A365 GUID via
`AGENT_ID_MAP_JSON`.

## State / checkpointing

Processed `(bucket, key, etag)` tuples are recorded in an Azure Table
named `S3PollerProcessed`. Re-running the timer skips anything already
in the table. If an object is overwritten in S3 (new ETag), it ships
again — same OTLP payload is idempotent on the A365 side because span
IDs are derived from input.

## Required app settings

| Setting | Example | Purpose |
|---|---|---|
| `AZ_FUNCTION_BASE_URL` | `https://func-bedrock-a365-15031.azurewebsites.net/api` | Existing transform Function App. |
| `AZ_FUNCTION_KEY` | `xxxxxxx…` | Function key for `?code=`. |
| `A365_TENANT_ID` | `badf1f56-…` | A365 tenant GUID. |
| `S3_BUCKET` | `your-bedrock-agent-traces-bucket` | Source bucket. |
| `S3_PREFIXES` | `agent_id=support-bot/,agent_id=hr-copilot/` | Comma-separated list of prefixes to list. Use a single empty string `""` to scan the whole bucket. |
| `AGENT_ID_MAP_JSON` | `{"support-bot":"a2ea8f0d-…"}` | bedrock `agent_id` → A365 GUID. |
| `DEFAULT_A365_AGENT_ID` *(optional)* | `a2ea8f0d-…` | Fallback for unmapped agent_ids; if unset, those are skipped. |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_REGION` | — | boto3 credentials (PoC only — see "Production auth" below). |
| `CHECKPOINT_TABLE_NAME` *(optional)* | `S3PollerProcessed` | Table name. Default `S3PollerProcessed`. |
| `MAX_OBJECTS_PER_RUN` *(optional)* | `500` | Hard cap per timer fire to bound runtime / Azure outbound cost. Default 500. |
| `POLL_CRON` *(optional)* | `0 */5 * * * *` | NCRONTAB. Default every 5 minutes. Set via app setting **before** deploy because the binding reads it at startup. |

`AzureWebJobsStorage` is required by the Functions runtime as usual — the
same storage account is reused for the checkpoint table.

## Production auth (S3)

For demo/PoC keep `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` in app
settings. For production, replace with **AWS OIDC federation**:

1. Enable system-assigned managed identity on the Function App.
2. Create an IAM role with a trust policy federated to your Entra tenant.
3. In code, swap `boto3.client("s3")` for an STS `AssumeRoleWithWebIdentity`
   call using an Entra token from the managed identity.

The transform endpoint already requires `AZ_FUNCTION_KEY`, so AWS-side
credentials are the only secret material left to harden.

## Deploy

```powershell
cd C:\src\Bedrock\bedrock-s3-poll-to-a365

# Build a venv and install deps for local debugging
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Local run (requires Azure Functions Core Tools + local.settings.json)
copy local.settings.json.example local.settings.json
# edit local.settings.json with your values
func start

# Deploy to Azure
$RG = "rg-a365-bedrock"
$APP = "func-bedrock-s3-poll-001"
$STG = "stbedrocks3poll001"
$LOC = "westus3"

az group create -n $RG -l $LOC -o none
az storage account create -g $RG -n $STG -l $LOC --sku Standard_LRS -o none
az functionapp create -g $RG -n $APP --storage-account $STG `
  --consumption-plan-location $LOC `
  --runtime python --runtime-version 3.11 --functions-version 4 --os-type Linux `
  --assign-identity '[system]' -o none

az functionapp config appsettings set -g $RG -n $APP --settings `
  AzureWebJobsFeatureFlags=EnableWorkerIndexing `
  AZ_FUNCTION_BASE_URL="https://func-bedrock-a365-15031.azurewebsites.net/api" `
  AZ_FUNCTION_KEY="<host-key>" `
  A365_TENANT_ID="badf1f56-284d-4dc5-ac59-0dd53900e743" `
  S3_BUCKET="your-bedrock-agent-traces-bucket" `
  S3_PREFIXES="agent_id=" `
  AGENT_ID_MAP_JSON='{"support-bot":"a2ea8f0d-588d-41f1-889e-3c0042f73ddb"}' `
  AWS_ACCESS_KEY_ID="<aws-key>" `
  AWS_SECRET_ACCESS_KEY="<aws-secret>" `
  AWS_REGION="us-east-1" `
  POLL_CRON="0 */5 * * * *" `
  -o none

func azure functionapp publish $APP
```

## Manual trigger / smoke test

The function exposes a sibling HTTP route `POST /api/poll-now` so you can
kick a poll cycle without waiting for the timer:

```powershell
$base = "https://$APP.azurewebsites.net/api"
$hostKey = (az functionapp keys list -g $RG -n $APP -o json | ConvertFrom-Json).functionKeys.default
Invoke-WebRequest -Method POST -Uri "$base/poll-now?code=$hostKey" -TimeoutSec 300
```

## Operational notes

* The poller is read-only against S3 and writes only its checkpoint
  table. Safe to run multiple replicas only behind a leader lock; for
  most volumes a single Consumption-plan instance is fine.
* `MAX_OBJECTS_PER_RUN` caps work per fire; if S3 produces faster than
  the timer drains, lower `POLL_CRON` interval or raise the cap.
* List requests are charged per 1,000 — narrow `S3_PREFIXES` for cost.
