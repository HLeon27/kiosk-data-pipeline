#!/bin/bash
#
# Script to reset the museum database
# Usage: ./reset_db.sh

#!/bin/bash

set -euo pipefail

# Find the repo root (where .env is located)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../../" && pwd)"
ENV_FILE="$REPO_ROOT/.env"

# Load environment variables
if [ -f "$ENV_FILE" ]; then
    set -a
    source "$ENV_FILE"
    set +a
else
    echo "Error: .env file not found at $ENV_FILE"
    exit 1
fi

psql -h "$DB_HOST" -p 5432 -U "$DB_USER" -d postgres -f "$REPO_ROOT/pipeline_week_two/schema.sql"

echo "Database reset complete."