package vitistack

import (
	"errors"
	"fmt"
	"strconv"
	"time"
)

const (
	envContinualPoll = "CONTROLLER_CONTINUAL_POLL_INTERVAL_IN_SECONDS"
	// envSecretPrefix is the variable v1 reads for the same prefix.
	envSecretPrefix = "SECRET_PREFIX"
)

// ControllerConfig holds configurable values for controllers, i.e. poll intervals, backoff, etc
type ControllerConfig struct {
	ContinualRequeuePollInterval time.Duration
	// SecretPrefix plus the cluster ID names the Secret that holds a
	// cluster's talosconfig and kubeconfig. v1 reads the same variable.
	SecretPrefix string
}

// LookupFunc looks up an environment variable, like os.LookupEnv.
type LookupFunc func(string) (string, bool)

func LoadConfig(lookupFunc LookupFunc) (ControllerConfig, error) {
	var cfg ControllerConfig
	var errs []error

	rawPollInt, ok := lookupFunc(envContinualPoll)
	if ok && rawPollInt != "" {
		pollInt, err := parseSecsAsDuration(rawPollInt)
		if err != nil {
			errs = append(errs, fmt.Errorf("parse env var %q: %w", envContinualPoll, err))
		}
		cfg.ContinualRequeuePollInterval = pollInt
	} else {
		errs = append(errs, fmt.Errorf("missing env var %s", envContinualPoll))
	}

	cfg.SecretPrefix, _ = lookupFunc(envSecretPrefix) // optional; empty as in v1

	if err := errors.Join(errs...); err != nil {
		return ControllerConfig{}, err
	}
	return cfg, nil
}

// parseSecsAsDuration reads a positive number of whole seconds, such as "10".
func parseSecsAsDuration(raw string) (time.Duration, error) {
	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds <= 0 {
		return 0, fmt.Errorf("must be a positive whole number of seconds, like 10, got %q", raw)
	}
	return time.Duration(seconds) * time.Second, nil
}
