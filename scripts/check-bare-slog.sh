#!/usr/bin/env bash
# check-bare-slog.sh -- Detects bare struct-field logger usage on hot-path files.
# These files MUST use observability.LogFromContext(ctx) for critical-path logging.
# Debug-level lines are exempt (they remain on struct logger by design).
# Lines with "nolint:bare-slog" comment are exempt (lifecycle/shutdown methods).
# Maintained file list -- add new hot-path files here as they are created.
set -euo pipefail

# Hot-path files that must use context-based correlation logging.
# Only Info/Error/Warn levels are checked (Debug is exempt).
HOT_PATH_FILES=(
    "internal/scheduler/wheelmanager.go"
    "internal/scheduler/promoter.go"
    "internal/dag/resolver.go"
    "internal/dag/sweep.go"
    "internal/control/service.go"
    "internal/retention/reaper.go"
)

# Hub has special exemption -- uses single-goroutine pattern with manual fields.
# Check separately with advisory-only rules.
HUB_FILES=(
    "internal/wsconn/hub.go"
)

ERRORS=0

for file in "${HOT_PATH_FILES[@]}"; do
    # Match patterns like: s.logger.Info, r.logger.Error, p.logger.Warn, wm.logger.Info
    # These indicate bare struct-field logger usage instead of LogFromContext.
    # Exclude Debug level (stays on struct logger by design).
    # Exclude comments and test files.
    if matches=$(grep -nE '\.[a-zA-Z]*logger\.(Info|Error|Warn)\(' "$file" 2>/dev/null | grep -v '^\s*//' | grep -v '_test.go' | grep -v 'nolint:bare-slog'); then
        echo "FAIL: $file has bare logger usage (use observability.LogFromContext instead):"
        echo "$matches"
        ERRORS=$((ERRORS + 1))
    fi
done

# Hub check: advisory only (hybrid pattern is intentional).
for file in "${HUB_FILES[@]}"; do
    if matches=$(grep -nE '\.[a-zA-Z]*logger\.(Info|Error|Warn)\(' "$file" 2>/dev/null | grep -v '^\s*//'); then
        echo "NOTE: $file uses struct logger (hybrid pattern -- verify executor_id fields are present):"
        echo "$matches" | head -5
    fi
done

if [ "$ERRORS" -gt 0 ]; then
    echo ""
    echo "Found bare logger usage in $ERRORS hot-path file(s)."
    echo "Fix: Replace s.logger.X(...) with observability.LogFromContext(ctx).X(...)"
    echo "See: internal/scheduler/materializer.go for the correct pattern."
    exit 1
fi

echo "OK: All hot-path files use correlation logging."
