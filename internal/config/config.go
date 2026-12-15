// once central Config for tunable parameters:
package config

import "time"

type Config struct {
	DataDir string //storage

	// Transaction lock handling
	LockWaitTimeout   time.Duration
	LockRetryInterval time.Duration

	// Background cleanup
	CleanupInterval time.Duration
}

func DefaultConfig() Config {
	return Config{
		DataDir:           "./data",
		LockWaitTimeout:   5 * time.Second,
		LockRetryInterval: 100 * time.Millisecond,
		CleanupInterval:   1 * time.Second,
	}
}

func TestConfig() Config {
	return Config{
		DataDir:           "",
		LockWaitTimeout:   500 * time.Millisecond,
		LockRetryInterval: 10 * time.Millisecond,
		CleanupInterval:   50 * time.Millisecond,
	}
}
