#!/usr/bin/env bash
# One-time Google Cloud setup so GitHub Actions can write to BigQuery with no
# key file at all (Workload Identity Federation).
#
#   bash infra/setup_gcp.sh
#
# Reads GCP_PROJECT from .env and the repo name from `gh`. Safe to re-run:
# every step checks whether its resource already exists.
#
# What it sets up:
#   1. APIs: IAM, IAM Credentials, Security Token Service
#   2. Service account ingest-gha: the identity the workflow runs as
#   3. BigQuery Job User on the project (run load and query jobs)
#   4. BigQuery Data Editor on the weather dataset only (not the whole project)
#   5. Workload identity pool "github" + OIDC provider "github-oidc" that trusts
#      GitHub's token issuer, restricted to this one repository
#   6. Permission for that repository, and nothing else, to act as ingest-gha
#   7. GitHub repo variables GCP_PROJECT, INGEST_SA, WIF_PROVIDER (IDs, not secrets)
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ -f .env ]]; then set -a; source .env; set +a; fi
: "${GCP_PROJECT:?Set GCP_PROJECT in .env}"

GITHUB_REPO="${GITHUB_REPO:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}"
SA_NAME="ingest-gha"
SA_EMAIL="${SA_NAME}@${GCP_PROJECT}.iam.gserviceaccount.com"
POOL="github"
PROVIDER="github-oidc"
PROJECT_NUMBER="$(gcloud projects describe "$GCP_PROJECT" --format='value(projectNumber)')"
POOL_PATH="projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${POOL}"
PROVIDER_NAME="${POOL_PATH}/providers/${PROVIDER}"
REPO_PRINCIPAL="principalSet://iam.googleapis.com/${POOL_PATH}/attribute.repository/${GITHUB_REPO}"

step() { echo; echo "==> $*"; }

# New service accounts take a few seconds to propagate before IAM bindings can
# reference them, so retry those steps briefly instead of failing.
retry() {
  local attempt
  for attempt in 1 2 3 4 5 6; do
    if "$@"; then return 0; fi
    echo "    not ready yet, retrying in 10s ($attempt/6)"
    sleep 10
  done
  return 1
}

echo "Project: $GCP_PROJECT (number $PROJECT_NUMBER)"
echo "Repo:    $GITHUB_REPO"

step "1. Enabling APIs: IAM, IAM Credentials, Security Token Service"
gcloud services enable iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com \
  --project "$GCP_PROJECT"

step "2. Service account $SA_EMAIL"
if gcloud iam service-accounts describe "$SA_EMAIL" --project "$GCP_PROJECT" >/dev/null 2>&1; then
  echo "    already exists"
else
  gcloud iam service-accounts create "$SA_NAME" --project "$GCP_PROJECT" \
    --display-name "GitHub Actions ingest" \
    --description "Runs the ingest workflows in $GITHUB_REPO"
fi

step "3. BigQuery Job User on the project"
retry gcloud projects add-iam-policy-binding "$GCP_PROJECT" \
  --member "serviceAccount:$SA_EMAIL" --role roles/bigquery.jobUser \
  --condition None --quiet >/dev/null
echo "    done"

step "4. BigQuery Data Editor on the ${BQ_DATASET:-weather} dataset only"
retry .venv/bin/python -m scripts.setup_bigquery --grant-writer "$SA_EMAIL"

step "5a. Workload identity pool '$POOL'"
if gcloud iam workload-identity-pools describe "$POOL" \
    --project "$GCP_PROJECT" --location global >/dev/null 2>&1; then
  echo "    already exists"
else
  gcloud iam workload-identity-pools create "$POOL" \
    --project "$GCP_PROJECT" --location global --display-name "GitHub Actions"
fi

step "5b. OIDC provider '$PROVIDER' (accepts tokens from $GITHUB_REPO only)"
if gcloud iam workload-identity-pools providers describe "$PROVIDER" \
    --project "$GCP_PROJECT" --location global --workload-identity-pool "$POOL" >/dev/null 2>&1; then
  echo "    already exists"
else
  gcloud iam workload-identity-pools providers create-oidc "$PROVIDER" \
    --project "$GCP_PROJECT" --location global --workload-identity-pool "$POOL" \
    --display-name "GitHub OIDC" \
    --issuer-uri "https://token.actions.githubusercontent.com" \
    --attribute-mapping "google.subject=assertion.sub,attribute.repository=assertion.repository,attribute.repository_owner=assertion.repository_owner" \
    --attribute-condition "assertion.repository == '${GITHUB_REPO}'"
fi

step "6. Let $GITHUB_REPO act as $SA_NAME"
retry gcloud iam service-accounts add-iam-policy-binding "$SA_EMAIL" \
  --project "$GCP_PROJECT" --role roles/iam.workloadIdentityUser \
  --member "$REPO_PRINCIPAL" --quiet >/dev/null
echo "    done"

step "7. GitHub repo variables (identifiers, not secrets)"
gh variable set GCP_PROJECT --repo "$GITHUB_REPO" --body "$GCP_PROJECT"
gh variable set INGEST_SA --repo "$GITHUB_REPO" --body "$SA_EMAIL"
gh variable set WIF_PROVIDER --repo "$GITHUB_REPO" --body "$PROVIDER_NAME"

echo
echo "Setup complete. Next: run the smoke-test workflow in GitHub Actions."
