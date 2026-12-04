package os

import (
	"os"
	"strconv"

	"github.com/donnyhardyanto/dxlib/errors"
)

import (
	"bufio"
	"strings"
)

func LoadEnvFile(filename string) error {
	_, err := os.Stat(filename)
	if os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return errors.Wrap(err, "ERROR_IN_LOAD_ENV_FILE_STAT_FILENAME")
	}

	file, err := os.Open(filename)
	if err != nil {
		return errors.Wrap(err, "ERROR_IN_LOAD_ENV_FILE_OPEN")
	}
	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			panic(err)
		}
	}(file)

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		// A blank line or a comment sets nothing, even when the comment holds
		// an "=" (a setting commented out).
		if trimmed := strings.TrimSpace(line); trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key, value := parts[0], parts[1]
		err := os.Setenv(key, value)
		if err != nil {
			return errors.Wrap(err, "ERROR_IN_LOAD_ENV_FILE_SETENV")
		}
	}

	if err := scanner.Err(); err != nil {
		return errors.Wrap(err, "ERROR_IN_LOAD_ENV_FILE_SCAN")
	}

	return nil
}

func GetEnvDefaultValue(key string, defaultValue string) string {
	value, isPresent := os.LookupEnv(key)
	if !isPresent {
		value = defaultValue
	}
	return value
}

// GetEnvDefaultWithFallback gets environment variable with fallback chain
// Tries keys in order, returns first non-empty value, or defaultValue if all are empty/unset
// Example: GetEnvDefaultWithFallback([]string{"ENCRYPTION_VAULT_ADDRESS", "VAULT_ADDRESS"}, "http://localhost:8200")
func GetEnvDefaultWithFallback(keys []string, defaultValue string) string {
	for _, key := range keys {
		value, isPresent := os.LookupEnv(key)
		if isPresent && value != "" {
			return value
		}
	}
	return defaultValue
}

func GetEnvDefaultValueAsInt(key string, defaultValue int) int {
	value, isPresent := os.LookupEnv(key)
	if !isPresent {
		return defaultValue
	}
	valueInt, err := strconv.Atoi(value)
	if err != nil {
		// Name the variable, so the operator knows which setting to fix; the
		// reason without the value, which is left out of logs.
		reason := err
		if numErr, ok := err.(*strconv.NumError); ok {
			reason = numErr.Err
		}
		panic(errors.Errorf("ENV_VALUE_IS_NOT_AN_INTEGER:%s:%v", key, reason))
	}
	return valueInt
}

func GetEnvDefaultValueAsBool(key string, defaultValue bool) bool {
	value, isPresent := os.LookupEnv(key)
	if !isPresent {
		return defaultValue
	}

	// Trim whitespace and convert to uppercase for case-insensitive comparison
	value = strings.TrimSpace(value)
	valueUpper := strings.ToUpper(value)

	// Accept TRUE in any case: "true", "True", "TRUE", "tRuE", etc. AND "1"
	if valueUpper == "TRUE" || value == "1" {
		return true
	}

	// Accept FALSE in any case: "false", "False", "FALSE", "fAlSe", etc. AND "0"
	if valueUpper == "FALSE" || value == "0" {
		return false
	}

	// Fallback: return default for unrecognized values
	return defaultValue
}
