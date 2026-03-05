package config

import "errors"

var (
	ErrFailedParseEnvVariables = errors.New("failed to parse env variables")
	ErrInvalidConfig           = errors.New("invalid config")
	ErrInvalidField            = errors.New("invalid field")
)
