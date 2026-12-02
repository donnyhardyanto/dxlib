package fcm

import (
	"context"
	"sync"

	firebase "firebase.google.com/go/v4"
	"firebase.google.com/go/v4/messaging"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/utils"
	"golang.org/x/time/rate"
	"google.golang.org/api/option"
)

/*
type Message struct {
	ID            int64
	ApplicationID int
	UserID        int
	Title         string
	Body          string
	Data          map[string]string
	Status        string
	RetryCount    int
	NextRetryTime time.Time
}*/

type FirebaseServiceAccount struct {
	App    *firebase.App
	Client *messaging.Client
	// CredentialVersion is the version the client was built from, as the
	// caller named it in StoreApplicationVersion (empty from
	// StoreApplication).
	CredentialVersion string
}

type FirebaseAppManager struct {
	ServiceAccounts sync.Map
	Limiter         *rate.Limiter

	// storeMu makes the check of the cached version and the replacement one
	// step, so two callers with the same new version build one client.
	storeMu sync.Mutex
}

func NewFirebaseAppManager() *FirebaseAppManager {
	return &FirebaseAppManager{
		Limiter: rate.NewLimiter(rate.Limit(500.0/60.0), 500), // 500 messages per minute
	}
}

func (fam *FirebaseAppManager) GetServiceAccount(applicationId int64) (*FirebaseServiceAccount, error) {
	firebaseApp, ok := fam.ServiceAccounts.Load(applicationId)
	if !ok {
		return nil, log.Log.ErrorAndCreateErrorf("SERVICE_ACCOUNT_NOT_FOUND:%d", applicationId)
	}
	return firebaseApp.(*FirebaseServiceAccount), nil
}

// StoreApplication returns the cached client of applicationId, or builds one
// from serviceAccountData and caches it. A cached client is returned whatever
// serviceAccountData holds; StoreApplicationVersion replaces it when the
// credential changes.
func (fam *FirebaseAppManager) StoreApplication(ctx context.Context, applicationId int64, serviceAccountData utils.JSON) (*FirebaseServiceAccount, error) {
	if firebaseApp, ok := fam.ServiceAccounts.Load(applicationId); ok {
		return firebaseApp.(*FirebaseServiceAccount), nil
	}
	fam.storeMu.Lock()
	defer fam.storeMu.Unlock()
	if firebaseApp, ok := fam.ServiceAccounts.Load(applicationId); ok {
		return firebaseApp.(*FirebaseServiceAccount), nil
	}
	return fam.build(ctx, applicationId, "", serviceAccountData, nil)
}

// StoreApplicationVersion returns the client of applicationId for the
// service account serviceAccountData at credentialVersion (a secret store's
// version number, a hash: any text that changes when the credential does).
// The cached client is returned while its version is credentialVersion; a
// different version builds a new client and replaces the cached one, so a
// rotated service account is used from that call on. A client already handed
// out keeps working with the credential it was built from.
//
// opts are added after the credentials, for example
// option.WithEndpoint(url) to send to a server other than FCM's: url
// replaces https://fcm.googleapis.com/v1, so requests go to
// url + "/projects/<project id>/messages:send". The service account's
// token_uri still says where the OAuth token is fetched.
func (fam *FirebaseAppManager) StoreApplicationVersion(ctx context.Context, applicationId int64, credentialVersion string, serviceAccountData utils.JSON, opts ...option.ClientOption) (*FirebaseServiceAccount, error) {
	if firebaseApp, ok := fam.ServiceAccounts.Load(applicationId); ok {
		if sa := firebaseApp.(*FirebaseServiceAccount); sa.CredentialVersion == credentialVersion {
			return sa, nil
		}
	}
	fam.storeMu.Lock()
	defer fam.storeMu.Unlock()
	if firebaseApp, ok := fam.ServiceAccounts.Load(applicationId); ok {
		if sa := firebaseApp.(*FirebaseServiceAccount); sa.CredentialVersion == credentialVersion {
			return sa, nil
		}
	}
	return fam.build(ctx, applicationId, credentialVersion, serviceAccountData, opts)
}

// build makes the client and caches it. Errors name the application and the
// version, never the service account's content.
func (fam *FirebaseAppManager) build(ctx context.Context, applicationId int64, credentialVersion string, serviceAccountData utils.JSON, opts []option.ClientOption) (*FirebaseServiceAccount, error) {
	serviceAccountJSON, err := utils.JSONToBytes(serviceAccountData)
	if err != nil {
		return nil, log.Log.ErrorAndCreateErrorf("FCM application %d credential version %q: marshal service account data: %v", applicationId, credentialVersion, err)
	}

	clientOptions := append([]option.ClientOption{option.WithCredentialsJSON(serviceAccountJSON)}, opts...)
	firebaseApp, err := firebase.NewApp(ctx, nil, clientOptions...)
	if err != nil {
		return nil, log.Log.ErrorAndCreateErrorf("FCM application %d credential version %q: create Firebase app: %v", applicationId, credentialVersion, err)
	}

	client, err := firebaseApp.Messaging(ctx)
	if err != nil {
		return nil, log.Log.ErrorAndCreateErrorf("FCM application %d credential version %q: create Messaging client: %v", applicationId, credentialVersion, err)
	}

	newServiceAccount := &FirebaseServiceAccount{
		App:               firebaseApp,
		Client:            client,
		CredentialVersion: credentialVersion,
	}

	fam.ServiceAccounts.Store(applicationId, newServiceAccount)
	return newServiceAccount, nil
}

func (fam *FirebaseAppManager) RemoveApp(applicationId int64) {
	fam.ServiceAccounts.Delete(applicationId)
}

var Manager *FirebaseAppManager

func init() {
	Manager = NewFirebaseAppManager()
}
