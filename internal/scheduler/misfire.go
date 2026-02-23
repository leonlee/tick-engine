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
	grace := time.Duration(graceWindowMs) * time.Millisecond
	age := now.Sub(scheduledTime)

	// Within grace window: always fire normally regardless of policy.
	if age <= grace {
		return MisfireDecision{
			ScheduledTime: scheduledTime,
			Action:        ActionFire,
			Policy:        "on_time",
		}
	}

	// Past grace window: apply the configured misfire policy.
	switch policy {
	case "skip":
		return MisfireDecision{
			ScheduledTime: scheduledTime,
			Action:        ActionSkip,
			Policy:        "skip",
		}

	case "fire_now":
		return MisfireDecision{
			ScheduledTime: scheduledTime,
			Action:        ActionFire,
			Policy:        "fire_now",
		}

	case "catch_up":
		// Fire ALL missed occurrences in sequence.
		return MisfireDecision{
			ScheduledTime: scheduledTime,
			Action:        ActionFire,
			Policy:        "catch_up",
		}

	case "next_only":
		// Skip all missed occurrences. The next regular scheduled
		// occurrence will fire on time.
		return MisfireDecision{
			ScheduledTime: scheduledTime,
			Action:        ActionSkip,
			Policy:        "next_only",
		}

	case "clamp":
		// Coalesce: only fire the LAST missed occurrence, skip all others.
		if idx == len(allMissed)-1 {
			return MisfireDecision{
				ScheduledTime: scheduledTime,
				Action:        ActionFire,
				Policy:        "clamp",
			}
		}
		return MisfireDecision{
			ScheduledTime: scheduledTime,
			Action:        ActionSkip,
			Policy:        "clamp",
		}

	default:
		// Default misfire policy is fire_now per CONTEXT.md.
		return MisfireDecision{
			ScheduledTime: scheduledTime,
			Action:        ActionFire,
			Policy:        "fire_now",
		}
	}
}
