package ratelimit

import (
	_ "embed"

	"github.com/redis/go-redis/v9"
)

//go:embed dual_token_bucket.lua
var dualTokenBucketLua string

//go:embed reconcile_tokens.lua
var reconcileTokensLua string

// DualTokenBucketScript executes atomic RPM + TPM check-and-deduct in a single EVALSHA round-trip.
var DualTokenBucketScript = redis.NewScript(dualTokenBucketLua)

// ReconcileTokensScript adjusts the TPM bucket after completion by delta = actual - estimated.
var ReconcileTokensScript = redis.NewScript(reconcileTokensLua)
