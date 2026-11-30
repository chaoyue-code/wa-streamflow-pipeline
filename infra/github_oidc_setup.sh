#!/usr/bin/env bash
# github_oidc_setup.sh
# Lets the GitHub Actions workflow write to the S3 bronze layer without stored AWS keys.
# GitHub issues a short-lived OIDC token per run; AWS swaps it for temporary credentials
# for this role. Only workflows on the main branch of this repo can assume the role.
#
# Run once from the project root. Requires: AWS CLI v2, credentials with IAM permissions.
# Prints the role ARN at the end: store it as the AWS_ROLE_ARN repo secret.

set -euo pipefail

BUCKET="chaoyue-wa-streamflow"
REPO="chaoyue-code/wa-streamflow-pipeline"
# GitHub's OIDC subject for this repo includes the owner and repo IDs, not just the names
# (seen in the token on 30 Nov 2026). IDs never change, so a renamed or re-created repo
# with the same name cannot assume this role. Check the token if this ever stops matching.
OIDC_SUB="repo:chaoyue-code@84948743/wa-streamflow-pipeline@1432921448:ref:refs/heads/main"
ROLE_NAME="github-actions-wa-streamflow"
POLICY_NAME="wa-streamflow-bronze-write"
OIDC_HOST="token.actions.githubusercontent.com"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
PROVIDER_ARN="arn:aws:iam::${ACCOUNT_ID}:oidc-provider/${OIDC_HOST}"

# --- Step 1: GitHub OIDC identity provider (one per AWS account) ---
if aws iam get-open-id-connect-provider --open-id-connect-provider-arn "$PROVIDER_ARN" >/dev/null 2>&1; then
  echo "OIDC provider already exists"
else
  # AWS validates GitHub's certificate itself; the thumbprint is required by the CLI but not used.
  aws iam create-open-id-connect-provider \
    --url "https://${OIDC_HOST}" \
    --client-id-list sts.amazonaws.com \
    --thumbprint-list 6938fd4d98bab03faadb97b34396831e3780aea1
  echo "Created OIDC provider"
fi

# --- Step 2: role that only this repo's main branch can assume ---
cat > /tmp/gha-trust.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Federated": "${PROVIDER_ARN}" },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "${OIDC_HOST}:aud": "sts.amazonaws.com",
          "${OIDC_HOST}:sub": "${OIDC_SUB}"
        }
      }
    }
  ]
}
EOF

if aws iam get-role --role-name "$ROLE_NAME" >/dev/null 2>&1; then
  aws iam update-assume-role-policy --role-name "$ROLE_NAME" --policy-document file:///tmp/gha-trust.json
  echo "Updated trust policy on existing role"
else
  aws iam create-role --role-name "$ROLE_NAME" \
    --assume-role-policy-document file:///tmp/gha-trust.json \
    --max-session-duration 3600 \
    --description "GitHub Actions: wa-streamflow-pipeline ingestion to S3 bronze" >/dev/null
  echo "Created role"
fi

# --- Step 3: permissions, bronze/ prefix only ---
# Ingestion reads existing bronze files to find each station's watermark, then writes new ones.
cat > /tmp/gha-s3-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": "arn:aws:s3:::${BUCKET}/bronze/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::${BUCKET}",
      "Condition": { "StringLike": { "s3:prefix": ["bronze/*"] } }
    }
  ]
}
EOF

aws iam put-role-policy --role-name "$ROLE_NAME" \
  --policy-name "$POLICY_NAME" \
  --policy-document file:///tmp/gha-s3-policy.json
echo "Attached S3 policy"

# --- Step 4: outputs for the workflow ---
echo
echo "AWS_ROLE_ARN (repo secret):"
aws iam get-role --role-name "$ROLE_NAME" --query Role.Arn --output text
echo "Bucket region (set AWS_REGION in the workflow to this; null means us-east-1):"
aws s3api get-bucket-location --bucket "$BUCKET" --query LocationConstraint --output text
