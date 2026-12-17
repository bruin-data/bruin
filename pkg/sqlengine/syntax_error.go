package sqlengine

import "errors"

// IsSyntaxError reports whether a Parse error means the query is invalid.
// A leftover token can be dialect syntax the parser doesn't implement.
func IsSyntaxError(err error) bool {
	var pe *ParseError
	var te *TokenError
	return errors.As(err, &te) || (errors.As(err, &pe) && len(pe.Errors) > 0 && pe.Errors[0].Description != "Invalid expression / Unexpected token")
}
