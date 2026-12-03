package simple

import (
	"context"
	"crypto/subtle"
	"strings"
	"time"

	"github.com/donnyhardyanto/dxlib/redis"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/google/uuid"
)

func Login(ctx context.Context, redis *redis.DXRedis, credentials []utils.JSON, key string, secret string, data utils.JSON, ttlSecond int) (isSuccess bool, sessionKey string, err error) {
	for _, credential := range credentials {
		cKey, ok := credential["key"].(string)
		if !ok {
			continue
		}
		if cKey == key {
			cSecret, ok := credential["secret"].(string)
			if !ok {
				continue
			}
			if subtle.ConstantTimeCompare([]byte(cSecret), []byte(secret)) == 1 {
				a, err := uuid.NewV7()
				if err != nil {
					return false, "", err
				}
				b, err := uuid.NewRandom()
				if err != nil {
					return false, "", err
				}
				c := a.String() + b.String()
				sessionKey := strings.ReplaceAll(c, "-", "")

				sessionKeyTTLAsDuration := time.Duration(ttlSecond) * time.Second
				sessionObject := utils.JSON{
					"key":  key,
					"data": data,
				}
				err = redis.Set(ctx, sessionKey, sessionObject, sessionKeyTTLAsDuration)
				if err != nil {
					return false, "", err
				}

				return true, sessionKey, nil
			}
		}

	}
	return false, "", nil
}

// isSessionKey reports whether s has the form Login makes: two UUIDs without
// their dashes, 64 lowercase hex characters.
func isSessionKey(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// Authenticate reads the session Login stored under session and renews its
// TTL. A value that is not of the form Login makes is refused before Redis is
// asked, so no other key of the instance can be read or given an expiry.
func Authenticate(ctx context.Context, redis *redis.DXRedis, session string, ttlSecond int) (isSuccess bool, data utils.JSON, err error) {
	if !isSessionKey(session) {
		return false, nil, nil
	}
	sessionKeyTTLAsDuration := time.Duration(ttlSecond) * time.Second

	sessionObject, err := redis.GetEx(ctx, session, sessionKeyTTLAsDuration)
	if err != nil {
		return false, nil, err
	}
	if sessionObject == nil {
		return false, sessionObject, nil
	}
	return true, sessionObject, nil
}
