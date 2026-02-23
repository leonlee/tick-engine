package scheduler

import "time"

// MisfireAction represents the action to take for a potentially misfired occurrence.
type MisfireAction int

const (
	// ActionFire creates the occurrence and associated job.
	ActionFire MisfireAction = iota
	// ActionSkip discards the missed occurrence.
	ActionSkip
)

// MisfireDecision captures the result of applying a misfire policy
// to a single occurrence.
type MisfireDecision struct {
	ScheduledTime time.Time
	Action        MisfireAction
	Policy        string // "on_time", "skip", "fire_now", "catch_up", "next_only", "clamp"
}

// ApplyMisfirePolicy evaluates a misfire policy for a given occurrence.
//
// Parameters:
//   - policy: the misfire policy name ("skip", "fire_now", "catch_up", "next_only", "clamp")
//   - graceWindowMs: milliseconds within which an occurrence is considered on-time
//   - scheduledTime: the intended fire time of the occurrence
//   - now: current wall-clock time
//   - allMissed: all missed occurrence times in chronological order
//   - idx: index of this occurrence within allMissed
//
// Returns a MisfireDecision indicating whether to fire or skip.
func ApplyMisfirePolicy(policy string, graceWindowMs int64, scheduledTime, now time.Time, allMissed []time.Time, idx int) MisfireDecision {
	return MisfireDecision{}
}
