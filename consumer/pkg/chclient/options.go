package chclient

import "log/slog"

type ClickHouseClientOptions struct {
	Logger   *slog.Logger
	Addr     []string
	Database string
	Username string
	Password string
}

type ClickHouseClientOption func(*ClickHouseClientOptions)

func WithLogger(logger *slog.Logger) ClickHouseClientOption {
	return func(o *ClickHouseClientOptions) {
		o.Logger = logger
	}
}

func WithAddr(addr ...string) ClickHouseClientOption {
	return func(o *ClickHouseClientOptions) {
		o.Addr = addr
	}
}

func WithDatabase(database string) ClickHouseClientOption {
	return func(o *ClickHouseClientOptions) {
		o.Database = database
	}
}

func WithUsername(username string) ClickHouseClientOption {
	return func(o *ClickHouseClientOptions) {
		o.Username = username
	}
}

func WithPassword(password string) ClickHouseClientOption {
	return func(o *ClickHouseClientOptions) {
		o.Password = password
	}
}
