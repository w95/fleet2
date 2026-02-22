#!/bin/bash
# Fleet on Fly.io — First-time setup script
set -euo pipefail

echo "=== Fleet on Fly.io Setup ==="

# Check flyctl is installed
if ! command -v fly &> /dev/null; then
    echo "Installing flyctl..."
    curl -L https://fly.io/install.sh | sh
fi

# Variables
CONTROL_APP="${CONTROL_APP:-fleet-control}"
BROWSER_APP="${BROWSER_APP:-fleet-browsers}"
DB_APP="${DB_APP:-fleet-db}"
REGION="${REGION:-iad}"
ORG="${FLY_ORG:-personal}"

echo "Control plane app: $CONTROL_APP"
echo "Browser machines app: $BROWSER_APP"
echo "Database app: $DB_APP"
echo "Region: $REGION"
echo "Org: $ORG"

# Create control plane app
echo "Creating control plane app..."
fly launch --name "$CONTROL_APP" --region "$REGION" --org "$ORG" --no-deploy || true

# Create browser machines app
echo "Creating browser machines app..."
fly apps create "$BROWSER_APP" --org "$ORG" || true

# Create Postgres
echo "Creating Postgres database..."
fly postgres create --name "$DB_APP" --region "$REGION" --vm-size shared-cpu-2x --org "$ORG" || true
fly postgres attach "$DB_APP" --app "$CONTROL_APP" || true

echo ""
echo "=== Setup complete ==="
echo ""
echo "Next steps:"
echo "1. Set secrets: fly secrets set --app $CONTROL_APP FLY_API_TOKEN=... API_KEYS=... ADMIN_TOKEN=..."
echo "2. Deploy: fly deploy --app $CONTROL_APP"
