package testing

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httputil"
	"sync"
	"testing"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
	dxlibv3HttpClient "github.com/donnyhardyanto/dxlib/utils/http/client"
	json2 "github.com/donnyhardyanto/dxlib/utils/json"
	"github.com/stretchr/testify/assert"
)

// Counter numbers THTTPClient's calls. THTTPClient changes it under counterMu.
var Counter = 0
var counterMu sync.Mutex

func DoHTTPClientTest(t *testing.T, mustSuccess bool, testName, method, url, contentType string, body []byte) *http.Response {
	defer func() {
		t.Logf("== Testing %s\n DONE ==", testName)
	}()

	t.Logf("== Testing %s\n START ==", testName)

	request, response, err := dxlibv3HttpClient.HTTPClient(context.Background(), method, url, dxlibv3HttpClient.HTTPHeader{
		"Content-Type":  contentType,
		"Cache-Control": "no-cache",
	}, body)
	if err != nil {
		t.Logf("Error in HTTPClient %s %s: %+v", method, url, err)
		t.FailNow()
		return nil
	}

	requestDump, err := httputil.DumpRequest(request, true)
	if err != nil {
		t.Logf("Error in DumpRequest (%v)", err.Error())
		t.FailNow()
		return nil
	}
	t.Logf("\nRaw Request :\n%v\n", string(requestDump))

	responseDump, err := httputil.DumpResponse(response, true)
	if err != nil {
		t.Logf("Error in DumpResponse (%v)", err.Error())
		t.FailNow()
		return response
	}
	t.Logf("\nRaw Response: \n%v\n", string(responseDump))

	if mustSuccess {
		if response.StatusCode != http.StatusOK {
			t.Logf("Error: should be success but not (%v)", response.StatusCode)
			t.FailNow()
			return response
		}
		return response
	}
	if response.StatusCode != http.StatusOK {
		return response
	}
	t.Logf("Error: should be fail but not (%v)", response.StatusCode)
	t.FailNow()
	return response
}

func ResponseBodyToJSON(t *testing.T, r *http.Response) (utils.JSON, error) {
	if r.StatusCode != http.StatusOK {
		err := errors.Errorf("response status code is not 200 (%v)", r.StatusCode)
		t.Log(err.Error())
		t.FailNow()
		return nil, err
	}
	v := utils.JSON{}
	bodyAll, err := io.ReadAll(r.Body)
	if err != nil {
		t.Logf("Error in reading all response body %v", r)
		t.FailNow()
		return nil, err
	}

	err = json.Unmarshal(bodyAll, &v)
	if err != nil {
		t.Logf("Error in unmarshall the response %v", r)
		t.FailNow()
		return nil, err
	}

	vAsString, err := json2.PrettyPrint(v)
	if err != nil {
		t.Logf("Error in pretty print the response %v", r)
		t.FailNow()
		return nil, err
	}

	t.Logf("response=\n%s\n", vAsString)
	return v, nil
}

// readJSONBody reads the response body as a JSON object whatever the status, so
// a negative test can read the error it was answered. An empty body gives
// false; a body that is not a JSON object fails the test.
func readJSONBody(t *testing.T, r *http.Response) (utils.JSON, bool) {
	bodyAll, err := io.ReadAll(r.Body)
	if err != nil {
		t.Logf("Error in reading all response body: %v", err)
		t.FailNow()
		return nil, false
	}
	if len(bodyAll) == 0 {
		return nil, false
	}
	v := utils.JSON{}
	if err := json.Unmarshal(bodyAll, &v); err != nil {
		t.Logf("Error in unmarshal the response body (status %d): %v", r.StatusCode, err)
		t.FailNow()
		return nil, false
	}
	return v, true
}

/*
* Style0: No 'code' on response body JSON
* Style1: 'code' on response body JSON
 */

func Style0HTTPClientTest(t *testing.T, mustSuccess bool, testName, method, url, contentType string, body []byte) (r utils.JSON) {
	r1 := DoHTTPClientTest(t, mustSuccess, testName, method, url, contentType, body)
	v, hasBody := readJSONBody(t, r1)
	if hasBody {
		vAsString, err := json2.PrettyPrint(v)
		if err != nil {
			t.Logf("Error in marshall the data %v", r1)
			t.FailNow()
			return v
		}
		t.Logf("\nResponse(JSON):\n%s\n", vAsString)
		if mustSuccess {
			if r1.StatusCode != http.StatusOK {
				t.Logf("StatusCode should be 200 OK, but has value=%v", r1.StatusCode)
				t.FailNow()
				return v
			}
		} else {
			t.Logf("Code should be not 200 OK, has value=%v", r1.StatusCode)
			return v
		}
		return v
	}
	return nil
}

func Style1HTTPClientTest(t *testing.T, mustSuccess bool, testName, method, url, contentType string, body []byte) (r utils.JSON) {
	r1 := DoHTTPClientTest(t, mustSuccess, testName, method, url, contentType, body)
	v, hasBody := readJSONBody(t, r1)
	if hasBody {
		vAsString, err := json2.PrettyPrint(v)
		if err != nil {
			t.Logf("Error in marshall the data %v", r1)
			t.FailNow()
			return v
		}
		t.Logf("\nResponse=\n%s\n", vAsString)
		code, ok := v["code"].(string)
		if !ok {
			t.Logf("Error in get the field 'code' %v", r1)
			t.FailNow()
			return v
		}
		if mustSuccess {
			if code != "OK" {
				t.Logf("Code should be OK, but has value=%v", code)
				t.FailNow()
				return v
			}
		} else {
			t.Logf("Code should be not OK, has value=%v", code)
			return v
		}
		return v
	}
	return nil
}

func THTTPClient(t *testing.T, mustStatusCode int, method string, url string, contentType string, body string) (responseBodyAsString string) {
	counterMu.Lock()
	Counter++
	v := Counter
	counterMu.Unlock()
	t.Logf("%d: ==== TEST START ====\nREQUEST ===\n%s %s\nContentType: %s\nBody:\n%s\n==\n\n", v, method, url, contentType, body)
	_, response, err := dxlibv3HttpClient.HTTPClientReadAll(context.Background(), method, url, map[string]string{"Content-Type": contentType}, body)
	if err != nil {
		t.Logf("EXECUTE ERROR === Error in making HTTP request %v\n", err.Error())
		t.FailNow()
		return ""
	}
	statusCode := response.StatusCode
	responseBodyAsString = response.BodyAsString()

	t.Logf("RESPONSE ===\n%d\nBody:\n%s\n===\n\n", statusCode, responseBodyAsString)
	assert.Equal(t, mustStatusCode, statusCode)
	t.Logf("%d: ==== TEST END   ====\n", v)
	return responseBodyAsString
}
