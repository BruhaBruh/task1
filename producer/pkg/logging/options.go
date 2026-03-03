package logging

import "log/slog"

type LoggerOptions struct {
	Level       slog.Level
	ServiceName string
	AddSource   bool
	IsJSON      bool
	SetDefault  bool
}

type LoggerOption func(*LoggerOptions)

func WithLevel(level string) LoggerOption {
	return func(o *LoggerOptions) {
		var l slog.Level
		if err := l.UnmarshalText([]byte(level)); err != nil {
			l = slog.LevelInfo
		}

		o.Level = l
	}
}

func WithServiceName(serviceName string) LoggerOption {
	return func(o *LoggerOptions) {
		o.ServiceName = serviceName
	}
}

func WithAddSource(addSource ...bool) LoggerOption {
	value := true
	if len(addSource) > 0 {
		value = addSource[0]
	}

	return func(o *LoggerOptions) {
		o.AddSource = value
	}
}

func WithIsJSON(isJSON ...bool) LoggerOption {
	value := true
	if len(isJSON) > 0 {
		value = isJSON[0]
	}

	return func(o *LoggerOptions) {
		o.IsJSON = value
	}
}

func WithSetDefault(setDefault ...bool) LoggerOption {
	value := true
	if len(setDefault) > 0 {
		value = setDefault[0]
	}

	return func(o *LoggerOptions) {
		o.SetDefault = value
	}
}
