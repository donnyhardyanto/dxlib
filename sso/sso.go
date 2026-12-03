package sso

import (
	"encoding/base64"
	"time"
	_ "time/tzdata"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/log"
	"github.com/donnyhardyanto/dxlib/redis"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/donnyhardyanto/dxlib/utils/crypto/rand"
	json2 "github.com/donnyhardyanto/dxlib/utils/json"
	"github.com/golang-jwt/jwt/v5"
)

var OrganizationManager DXOrganizationsManager

type DXOrganization struct {
	NameId                           string
	Name                             string
	HMACSecret                       string
	AuthenticationMethod             string
	DatabaseNameId                   string
	DatabaseTableUser                string
	DatabaseTableUserFieldUserId     string
	DatabaseTableUserFieldUserLogin  string
	DatabaseTablePassword            string
	DatabaseTablePasswordFieldUserId string
	DatabaseTablePasswordFieldValue  string

	RemoteServiceLoginRequestUrl                   string
	RemoteServiceLoginRequestMethod                string
	RemoteServiceLoginRequestPayload               utils.JSON
	RemoteServiceLoginResponseFieldPathStatus      string
	RemoteServiceLoginResponseFieldStatusIfSuccess string
	RemoteServiceLoginResponseFieldPathAccessToken string
	RemoteServiceLoginResponseFieldPathData        string

	RemoteServiceUserViewRequestUrl                   string
	RemoteServiceUserViewRequestMethod                string
	RemoteServiceUserViewRequestPayload               utils.JSON
	RemoteServiceUserViewResponseFieldPathStatus      string
	RemoteServiceUserViewResponseFieldStatusIfSuccess string
	RemoteServiceUserViewResponseFieldPathAccessToken string
	RemoteServiceUserViewResponseFieldPathData        string

	RemoteServiceProxyRequestUrl                    string `json:"remote_service_proxy_request_url"`
	RemoteServiceProxyRequestMethod                 string `json:"remote_service_proxy_request_method"`
	RemoteServiceProxyRequestFieldPathUserLoginData string `json:"remote_service_proxy_request_field_path_user_login_data"`
	RemoteServiceProxyRequestFieldPathPayload       string `json:"remote_service_proxy_request_field_path_payload"`

	RemoteServiceProxyResponseFieldPathStatus        string `json:"remote_service_proxy_response_field_path_status"`
	RemoteServiceProxyResponseFieldStatusIfSuccess   string `json:"remote_service_proxy_response_field_status_if_success"`
	RemoteServiceProxyResponseFieldPathAccessToken   string `json:"remote_service_proxy_response_field_path_access_token"`
	RemoteServiceProxyResponseFieldPathUserLoginData string `json:"remote_service_proxy_response_field_path_user_login_data"`
	RemoteServiceProxyResponseFieldPathResponse      string `json:"remote_service_proxy_response_field_path_response"`

	RemoteServiceProfileUrl               string
	RemoteServiceProfileUrlMethod         string
	RemoteServiceProfileUrlMapFieldUserId string
	RedisNameId                           string
	AccessTokenTimeoutDurationSec         int64
	Applications                          utils.JSON
	Database                              *databases.DXDatabase
	Redis                                 *redis.DXRedis
}

type DXOrganizationsManager struct {
	Organizations map[string]*DXOrganization
}

func (om *DXOrganizationsManager) NewOrganization(nameid string) *DXOrganization {
	org := DXOrganization{
		NameId: nameid,
	}
	om.Organizations[nameid] = &org
	return &org
}

func (om *DXOrganizationsManager) GetValidOrganizationAndApplication(organizationNameId, applicationNameid string) (org *DXOrganization, applicationSettings utils.JSON, err error) {
	organization, ok := om.Organizations[organizationNameId]
	if !ok {
		err = errors.Errorf("invalid Organization nameId %s", organizationNameId)
		return nil, nil, err
	}
	applicationSettings, ok = (*organization).Applications[applicationNameid].(utils.JSON)
	if !ok {
		err = errors.Errorf("invalid FCMApplication nameId %s for Organization %s", applicationNameid, organizationNameId)
		return nil, nil, err
	}
	return organization, applicationSettings, nil
}

// organizationFields reads an organization's settings and keeps the first
// field that is missing or not of the type asked for.
type organizationFields struct {
	d   utils.JSON
	err error
}

func (f *organizationFields) str(key string) string {
	v, ok := f.d[key].(string)
	if !ok && f.err == nil {
		f.err = errors.Errorf("SSO_ORGANIZATION_FIELD_INVALID:%s:want_string:got_%T", key, f.d[key])
	}
	return v
}

func (f *organizationFields) json(key string) utils.JSON {
	v, ok := f.d[key].(utils.JSON)
	if !ok && f.err == nil {
		f.err = errors.Errorf("SSO_ORGANIZATION_FIELD_INVALID:%s:want_object:got_%T", key, f.d[key])
	}
	return v
}

func (o *DXOrganization) ApplyData(d utils.JSON) (err error) {
	// Every field is read through field, which records the first one missing
	// or of the wrong type; ApplyData then returns that as its error instead
	// of panicking on a type assertion.
	field := &organizationFields{d: d}
	o.NameId = field.str("nameid")
	o.Name = field.str("name")
	o.HMACSecret = field.str("hmac_secret")
	o.RedisNameId = field.str("redis_nameid")
	o.AuthenticationMethod = field.str("authentication_method")
	if field.err != nil {
		return field.err
	}
	switch o.AuthenticationMethod {
	case "db_password":
		o.DatabaseNameId = field.str("database_nameid")
		o.DatabaseTableUser = field.str("database_table_user")
		o.DatabaseTableUserFieldUserLogin = field.str("database_table_user_field_user_login")
		// The id column has its own key; a configuration written before it
		// existed keeps the login column, which is what every earlier release
		// read for both.
		if _, ok := d["database_table_user_field_user_id"]; ok {
			o.DatabaseTableUserFieldUserId = field.str("database_table_user_field_user_id")
		} else {
			o.DatabaseTableUserFieldUserId = o.DatabaseTableUserFieldUserLogin
		}
		o.DatabaseTablePassword = field.str("database_table_password")
		o.DatabaseTablePasswordFieldUserId = field.str("database_table_password_field_user_id")
		o.DatabaseTablePasswordFieldValue = field.str("database_table_password_field_value")
	case "url":
		o.RemoteServiceLoginRequestUrl = field.str("remote_service_login_request_url")
		o.RemoteServiceLoginRequestMethod = field.str("remote_service_login_request_method")
		o.RemoteServiceLoginRequestPayload = field.json("remote_service_login_request_payload")
		o.RemoteServiceLoginResponseFieldPathStatus = field.str("remote_service_login_response_field_path_status")
		o.RemoteServiceLoginResponseFieldStatusIfSuccess = field.str("remote_service_login_response_field_status_if_success")
		o.RemoteServiceLoginResponseFieldPathAccessToken = field.str("remote_service_login_response_field_path_access_token")
		o.RemoteServiceLoginResponseFieldPathData = field.str("remote_service_login_response_field_path_data")

		o.RemoteServiceUserViewRequestUrl = field.str("remote_service_user_view_request_url")
		o.RemoteServiceUserViewRequestMethod = field.str("remote_service_user_view_request_method")
		o.RemoteServiceUserViewRequestPayload = field.json("remote_service_user_view_request_payload")
		o.RemoteServiceUserViewResponseFieldPathStatus = field.str("remote_service_user_view_response_field_path_status")
		o.RemoteServiceUserViewResponseFieldStatusIfSuccess = field.str("remote_service_user_view_response_field_status_if_success")
		o.RemoteServiceUserViewResponseFieldPathData = field.str("remote_service_user_view_response_field_path_data")
	default:
		return errors.Errorf("invalid AuthenticationMethod %s", o.AuthenticationMethod)
	}

	o.Applications = field.json("applications")
	if field.err != nil {
		return field.err
	}
	o.Database = databases.Manager.Get(o.DatabaseNameId)
	o.Redis = redis.Manager.Redises[o.RedisNameId]
	o.AccessTokenTimeoutDurationSec, err = json2.GetInt64(d, "access_token_timeout_duration_sec")
	if err != nil {
		err := log.Log.PanicAndCreateErrorf("DXOrganization/ApplyData", "Can not case AccessTokenTimeoutDurationSec tp Int64 (%v)", err.Error())
		return err
	}
	return nil
}

func GenerateAccessToken(hmacSecret string) (string, error) {
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"data1": rand.RandomData(256),
		"nbf":   time.Now().Unix(),
	})
	tokenString, err := token.SignedString([]byte(hmacSecret))
	return tokenString, err
}

func GenerateAPIKey(hmacSecret string) (string, error) {
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"data1": rand.RandomData(256),
		"nbf":   time.Now().Unix(),
	})
	tokenString, err := token.SignedString([]byte(hmacSecret))
	h := jwt.SigningMethodHS512.Hash.New()
	h.Write([]byte(tokenString))
	key := base64.RawStdEncoding.EncodeToString(h.Sum(nil))
	return key, err
}

func init() {
	OrganizationManager = DXOrganizationsManager{
		Organizations: map[string]*DXOrganization{},
	}
}
