package request

import (
	"fmt"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/oklog/ulid/v2"
	"github.com/robfig/cron/v3"
	"github.com/tickengine/tick-engine/internal/api/response"
)

// validate is the singleton validator instance, initialized once at package load.
var validate *validator.Validate

// cronParser supports standard 5-field cron expressions plus descriptors
// (e.g., @every 5m, @hourly). Does NOT include seconds field.
var cronParser = cron.NewParser(
	cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

func init() {
	validate = validator.New(validator.WithRequiredStructEnabled())
	validate.RegisterValidation("iana_tz", validateIANATimezone)     //nolint:errcheck
	validate.RegisterValidation("ulid", validateULID)                //nolint:errcheck
	validate.RegisterValidation("cron_expr", validateCronExpr)       //nolint:errcheck
	validate.RegisterValidation("misfire_policy", validateMisfirePolicy) //nolint:errcheck
}

// Validate validates a struct and returns field-level errors suitable for
// the RFC 9457 ProblemDetail Errors array. Returns nil if validation passes.
func Validate(s interface{}) []response.FieldError {
	err := validate.Struct(s)
	if err == nil {
		return nil
	}

	validationErrors, ok := err.(validator.ValidationErrors)
	if !ok {
		return []response.FieldError{
			{Field: "unknown", Message: err.Error()},
		}
	}

	fieldErrors := make([]response.FieldError, 0, len(validationErrors))
	for _, fe := range validationErrors {
		fieldErrors = append(fieldErrors, response.FieldError{
			Field:   toJSONFieldName(fe),
			Message: tagToMessage(fe),
		})
	}
	return fieldErrors
}

// toJSONFieldName converts the validator field namespace to a JSON-friendly name.
// Uses the struct field name in lowercase as fallback.
func toJSONFieldName(fe validator.FieldError) string {
	// fe.Field() returns the struct field name, which matches the json tag
	// in most cases for our DTOs. We lowercase it for consistency.
	return fe.Field()
}

// tagToMessage maps validation tags to human-readable messages.
func tagToMessage(fe validator.FieldError) string {
	switch fe.Tag() {
	case "required":
		return "field is required"
	case "iana_tz":
		return "must be a valid IANA timezone (e.g., America/Chicago)"
	case "ulid":
		return "must be a valid ULID"
	case "cron_expr":
		return "must be a valid cron expression"
	case "misfire_policy":
		return "must be one of: skip, fire_now, catch_up, next_only, clamp"
	case "min":
		return fmt.Sprintf("must be at least %s", fe.Param())
	case "max":
		return fmt.Sprintf("must be at most %s", fe.Param())
	case "oneof":
		return fmt.Sprintf("must be one of: %s", fe.Param())
	case "dive":
		return "contains an invalid element"
	default:
		return fmt.Sprintf("failed %s validation", fe.Tag())
	}
}

// validateIANATimezone checks if the field value is a valid IANA timezone string.
func validateIANATimezone(fl validator.FieldLevel) bool {
	_, err := time.LoadLocation(fl.Field().String())
	return err == nil
}

// validateULID checks if the field value is a valid ULID string.
func validateULID(fl validator.FieldLevel) bool {
	_, err := ulid.Parse(fl.Field().String())
	return err == nil
}

// validateCronExpr checks if the field value is a valid cron expression.
// Supports 5-field standard cron plus descriptors (@every, @hourly, etc.).
func validateCronExpr(fl validator.FieldLevel) bool {
	_, err := cronParser.Parse(fl.Field().String())
	return err == nil
}

// validateMisfirePolicy checks if the field value is a recognized misfire policy.
func validateMisfirePolicy(fl validator.FieldLevel) bool {
	switch fl.Field().String() {
	case "skip", "fire_now", "catch_up", "next_only", "clamp":
		return true
	default:
		return false
	}
}
