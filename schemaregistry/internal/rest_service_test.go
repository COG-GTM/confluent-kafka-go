/**
 * Copyright 2022 Confluent Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package internal

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rest"
	"golang.org/x/oauth2"
)

// TestConfigureTLS tests the configureTLS function called while creating a new
// REST client.
func TestConfigureTLS(t *testing.T) {
	tlsConfig := &tls.Config{}
	config := &ClientConfig{}

	// Empty config.
	if err := ConfigureTLS(config, tlsConfig); err != nil {
		t.Errorf("Should work with empty config, got %s", err)
	}

	// Valid CA.
	config.SslCaLocation = "../test/secrets/rootCA.crt"
	if err := ConfigureTLS(config, tlsConfig); err != nil {
		t.Errorf("Should work with valid CA, got %s", err)
	}

	// Invalid CA.
	config.SslCaLocation = "../test/secrets/rootCA.crt.malformed"
	if err := ConfigureTLS(config, tlsConfig); err == nil ||
		!strings.HasPrefix(err.Error(), "could not parse certificate from") {
		t.Errorf(
			"Should not work with invalid CA with the give appropriate error, got err = %s",
			err)
	}

	config.SslCaLocation = ""

	// Valid certificate and key.
	config.SslCertificateLocation = "../test/secrets/rootCA.crt"
	config.SslKeyLocation = "../test/secrets/rootCA.key"
	if err := ConfigureTLS(config, tlsConfig); err != nil {
		t.Errorf("Should work with valid certificate and key, got %s", err)
	}

	// Valid certificate and non-existent key.
	config.SslCertificateLocation = "../test/secrets/rootCA.crt"
	config.SslKeyLocation = ""
	if err := ConfigureTLS(config, tlsConfig); err == nil ||
		!strings.HasPrefix(err.Error(),
			"SslKeyLocation needs to be provided if using SslCertificateLocation") {
		t.Errorf(
			"Should not work with non-existent keys and give appropriate error, got err = %s",
			err)
	}

	// Invalid certificate.
	config.SslCertificateLocation = "../test/secrets/rootCA.crt.malformed"
	config.SslKeyLocation = "../test/secrets/rootCA.key"
	if err := ConfigureTLS(config, tlsConfig); err == nil {
		t.Error("Should not work with invalid certificate")
	}

	// All three of CA, certificate and key valid.
	config.SslCertificateLocation = "../test/secrets/rootCA.crt"
	config.SslKeyLocation = "../test/secrets/rootCA.key"
	config.SslCaLocation = "../test/secrets/rootCA.crt"
	if err := ConfigureTLS(config, tlsConfig); err != nil {
		t.Errorf("Should work with valid CA, certificate and key, got %s", err)
	}
}

func TestNewAuthenticationHeaderProvider(t *testing.T) {
	url, err := url.Parse("mock://")
	if err != nil {
		t.Errorf("Should work with empty config, got %s", err)
	}

	config := &ClientConfig{}

	config.BearerAuthCredentialsSource = "STATIC_TOKEN"
	config.BasicAuthCredentialsSource = "URL"

	var provider AuthenticationHeaderProvider

	_, err = NewAuthenticationHeaderProvider(url, config)
	if err == nil {
		t.Errorf("Should not work with both basic auth source and bearer auth source")
	}

	// testing bearer auth
	config.BasicAuthCredentialsSource = ""
	_, err = NewAuthenticationHeaderProvider(url, config)
	if err == nil {
		t.Errorf("Should not work if bearer auth token is empty")
	}

	config.BearerAuthToken = "token"
	config.BearerAuthLogicalCluster = "lsrc-123"
	config.BearerAuthIdentityPoolID = "poolID"
	provider, err = NewAuthenticationHeaderProvider(url, config)
	if err != nil {
		t.Errorf("Should work with bearer auth token, got %s", err)
	} else {
		authField, _ := provider.GetAuthenticationHeader()
		if authField != "Bearer "+config.BearerAuthToken {
			t.Errorf("Should have header with key Authorization")
		}
		providerIdentityPoolID, _ := provider.GetIdentityPoolID()
		if providerIdentityPoolID != config.BearerAuthIdentityPoolID {
			t.Errorf("Should have identity pool id %s", config.BearerAuthIdentityPoolID)
		}
		providerLogicalCluster, _ := provider.GetLogicalCluster()
		if providerLogicalCluster != config.BearerAuthLogicalCluster {
			t.Errorf("Should have logical cluster %s", config.BearerAuthLogicalCluster)
		}
	}

	config.BearerAuthCredentialsSource = "other"
	_, err = NewAuthenticationHeaderProvider(url, config)
	if err == nil {
		t.Errorf("Should not work if bearer auth source is invalid")
	}

	// testing basic auth
	config.BearerAuthCredentialsSource = ""
	config.BasicAuthCredentialsSource = "USER_INFO"
	config.BasicAuthUserInfo = "username:password"
	provider, err = NewAuthenticationHeaderProvider(url, config)
	if err != nil {
		t.Errorf("Should work with basic auth token, got %s", err)
	} else if authField, _ := provider.GetAuthenticationHeader(); authField != "Basic "+encodeBasicAuth(config.BasicAuthUserInfo) {
		t.Errorf("Should return encoded basic auth token")
	} else if providerIdentityPoolID, _ := provider.GetIdentityPoolID(); providerIdentityPoolID != "" {
		t.Errorf("Should not have identity pool id %s", providerIdentityPoolID)
	} else if providerLogicalCluster, _ := provider.GetLogicalCluster(); providerLogicalCluster != "" {
		t.Errorf("Should not have logical cluster %s", providerLogicalCluster)
	}

	config.BasicAuthCredentialsSource = "URL"
	_, err = NewAuthenticationHeaderProvider(url, config)
	if err != nil {
		t.Errorf("Should work with basic auth token, got %s", err)
	}

	config.BasicAuthCredentialsSource = "SASL_INHERIT"
	config.SaslUsername = "username"
	config.SaslPassword = "password"
	_, err = NewAuthenticationHeaderProvider(url, config)
	if err != nil {
		t.Errorf("Should work with basic auth token, got %s", err)
	} else if authField, _ := provider.GetAuthenticationHeader(); authField != "Basic "+encodeBasicAuth(config.BasicAuthUserInfo) {
		t.Errorf("Should return encoded basic auth token")
	} else if providerIdentityPoolID, _ := provider.GetIdentityPoolID(); providerIdentityPoolID != "" {
		t.Errorf("Should not have identity pool id %s", providerIdentityPoolID)
	} else if providerLogicalCluster, _ := provider.GetLogicalCluster(); providerLogicalCluster != "" {
		t.Errorf("Should not have logical cluster %s", providerLogicalCluster)
	}

	config.BasicAuthCredentialsSource = "other"
	_, err = NewAuthenticationHeaderProvider(url, config)
	if err == nil {
		t.Errorf("Should not work if basic auth source is invalid")
	}
}

func TestFullJitter(t *testing.T) {
	config := &ClientConfig{}

	config.MaxRetries = 2
	config.RetriesWaitMs = 1000
	config.RetriesMaxWaitMs = 20000

	rs, _ := NewRestService(config)
	for i := 0; i < 10; i++ {
		v := fullJitter(i, rs.ceilingRetries, rs.retriesMaxWaitMs, rs.retriesWaitMs)
		var d time.Duration
		if i < 5 {
			d = time.Duration(
				math.Pow(2, float64(i))*float64(config.RetriesWaitMs)) * time.Millisecond
		} else {
			d = time.Duration(config.RetriesMaxWaitMs) * time.Millisecond
		}
		if v < 0 || v > d {
			t.Errorf("Value %d should be between 0 and %d ms", v, d)
		}
	}
}

func TestOAuthBearerAuthConfig(t *testing.T) {
	config := &ClientConfig{}

	config.BearerAuthCredentialsSource = "OAUTHBEARER"

	_, err := NewRestService(config)
	if !strings.Contains(err.Error(), "bearer.auth.issuer.endpoint.url") {
		t.Errorf("should have error about bearer.auth.issuer.endpoint.url")
	}

	config.BearerAuthIssuerEndpointURL = "https://example.com/oauth/token"
	_, err = NewRestService(config)

	if !strings.Contains(err.Error(), "bearer.auth.client.id") {
		t.Errorf("should have error about bearer.auth.client.id, got %s", err)
	}

	config.BearerAuthClientID = "client_id"
	_, err = NewRestService(config)

	if !strings.Contains(err.Error(), "bearer.auth.client.secret") {
		t.Errorf("should have error about bearer.auth.client.secret")
	}

	config.BearerAuthClientSecret = "client_secret"
	_, err = NewRestService(config)

	if !strings.Contains(err.Error(), "bearer.auth.identity.pool.id") {
		t.Errorf("should have error about bearer.auth.identity.pool.id")
	}
	config.BearerAuthIdentityPoolID = "pool_id"
	_, err = NewRestService(config)

	if !strings.Contains(err.Error(), "bearer.auth.logical.cluster") {
		t.Errorf("should have error about bearer.auth.logical.cluster")
	}

	config.BearerAuthLogicalCluster = "lsrc-123"
	_, err = NewRestService(config)
	if err != nil {
		t.Errorf("should work with oauth bearer auth config, got %s", err)
	}
}

type CustomHeaderProvider struct {
	token                        string
	schemaRegistryLogicalCluster string
	identityPoolID               string
}

func (p *CustomHeaderProvider) GetAuthenticationHeader() (string, error) {
	return "Bearer " + p.token, nil
}

func (p *CustomHeaderProvider) GetIdentityPoolID() (string, error) {
	return p.identityPoolID, nil
}
func (p *CustomHeaderProvider) GetLogicalCluster() (string, error) {
	return p.schemaRegistryLogicalCluster, nil
}

func TestCustomOAuthProvider(t *testing.T) {
	config := &ClientConfig{}

	config.BearerAuthCredentialsSource = "OAUTHBEARER"
	config.AuthenticationHeaderProvider = &CustomHeaderProvider{
		token:                        testToken,
		schemaRegistryLogicalCluster: testLogicalCluster,
		identityPoolID:               testIdentityPoolID,
	}

	_, err := NewRestService(config)
	if !strings.Contains(err.Error(), "cannot have bearer.auth.credentials.source oauthbearer") {
		t.Errorf("should have error with custom oauth provider and OAUTHBEARER")
	}

	config.BearerAuthCredentialsSource = "CUSTOM"
	_, err = NewRestService(config)
	if err != nil {
		t.Errorf("should work with custom oauth provider and CUSTOM")
	}
}

func TestSetAuthenticationHandlers(t *testing.T) {
	config := &ClientConfig{}

	config.BearerAuthCredentialsSource = "OAUTHBEARER"
	config.AuthenticationHeaderProvider = &CustomHeaderProvider{
		token:                        testToken,
		schemaRegistryLogicalCluster: testLogicalCluster,
		identityPoolID:               testIdentityPoolID,
	}
	config.BearerAuthCredentialsSource = "CUSTOM"
	rs, err := NewRestService(config)

	if err != nil {
		t.Errorf("should work with custom oauth provider and CUSTOM")
	}

	SetAuthenticationHeaders(config.AuthenticationHeaderProvider, &rs.headers)

	if rs.headers.Get("Authorization") != "Bearer "+testToken {
		t.Errorf("should have Authorization header with value Bearer token")
	}
	if rs.headers.Get("Target-Sr-Cluster") != testLogicalCluster {
		t.Errorf("should have Target-Sr-Cluster header with value lsrc-123")
	}
	if rs.headers.Get("Confluent-Identity-Pool-Id") != testIdentityPoolID {
		t.Errorf("should have Confluent-Identity-Pool-Id header with value pool_id")
	}
}

func TestNoAuthProviderSetAuthenticationHeaders(t *testing.T) {
	config := &ClientConfig{}

	rs, err := NewRestService(config)

	if err != nil {
		t.Errorf("should work with no auth provider")
	}

	err = SetAuthenticationHeaders(config.AuthenticationHeaderProvider, &rs.headers)

	if err != nil {
		t.Errorf("should work with no auth provider, got err %s", err)
	}
}

func createMockServer(statusCode int, responseBody interface{}) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(statusCode)
		if responseBody != nil {
			json.NewEncoder(w).Encode(responseBody)
		}
	}))
}

func createRestServiceWithURL(serverURL string) (*RestService, error) {
	config := &ClientConfig{
		SchemaRegistryURL: serverURL,
		RequestTimeoutMs:  5000,
		MaxRetries:        0,
		RetriesWaitMs:     100,
		RetriesMaxWaitMs:  1000,
	}
	return NewRestService(config)
}

func TestHTTP400BadRequest(t *testing.T) {
	errorResp := rest.Error{
		Code:    400,
		Message: "Bad Request: Invalid request format",
	}
	server := createMockServer(400, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 400 Bad Request, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 400 {
		t.Errorf("Expected error code 400, got %d", restErr.Code)
	}
}

func TestHTTP401Unauthorized(t *testing.T) {
	errorResp := rest.Error{
		Code:    401,
		Message: "Unauthorized: Missing or invalid credentials",
	}
	server := createMockServer(401, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 401 Unauthorized, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 401 {
		t.Errorf("Expected error code 401, got %d", restErr.Code)
	}
}

func TestHTTP403Forbidden(t *testing.T) {
	errorResp := rest.Error{
		Code:    403,
		Message: "Forbidden: Insufficient permissions",
	}
	server := createMockServer(403, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 403 Forbidden, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 403 {
		t.Errorf("Expected error code 403, got %d", restErr.Code)
	}
}

func TestHTTP404SubjectNotFound(t *testing.T) {
	errorResp := rest.Error{
		Code:    40401,
		Message: "Subject not found",
	}
	server := createMockServer(404, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects/test-subject/versions", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 404 Subject Not Found, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 40401 {
		t.Errorf("Expected error code 40401, got %d", restErr.Code)
	}
}

func TestHTTP404SchemaNotFound(t *testing.T) {
	errorResp := rest.Error{
		Code:    40403,
		Message: "Schema not found",
	}
	server := createMockServer(404, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/schemas/ids/999", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 404 Schema Not Found, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 40403 {
		t.Errorf("Expected error code 40403, got %d", restErr.Code)
	}
}

func TestHTTP404VersionNotFound(t *testing.T) {
	errorResp := rest.Error{
		Code:    40402,
		Message: "Version not found",
	}
	server := createMockServer(404, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects/test-subject/versions/999", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 404 Version Not Found, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 40402 {
		t.Errorf("Expected error code 40402, got %d", restErr.Code)
	}
}

func TestHTTP409Conflict(t *testing.T) {
	errorResp := rest.Error{
		Code:    409,
		Message: "Conflict: Schema registration conflict",
	}
	server := createMockServer(409, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("POST", "/subjects/test-subject/versions", map[string]string{"schema": "{}"})
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 409 Conflict, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 409 {
		t.Errorf("Expected error code 409, got %d", restErr.Code)
	}
}

func TestHTTP422InvalidSchema(t *testing.T) {
	errorResp := rest.Error{
		Code:    42201,
		Message: "Invalid Avro schema",
	}
	server := createMockServer(422, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("POST", "/subjects/test-subject/versions", map[string]string{"schema": "invalid"})
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 422 Invalid Schema, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 42201 {
		t.Errorf("Expected error code 42201, got %d", restErr.Code)
	}
}

func TestHTTP422InvalidSchemaMetadata(t *testing.T) {
	errorResp := rest.Error{
		Code:    42202,
		Message: "Invalid schema metadata",
	}
	server := createMockServer(422, errorResp)
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("POST", "/subjects/test-subject/versions", map[string]string{"schema": "{}"})
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 422 Invalid Schema Metadata, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 42202 {
		t.Errorf("Expected error code 42202, got %d", restErr.Code)
	}
}

func TestHTTP500InternalServerError(t *testing.T) {
	errorResp := rest.Error{
		Code:    50001,
		Message: "Error in the backend data store",
	}
	server := createMockServer(500, errorResp)
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        0,
		RetriesWaitMs:     100,
		RetriesMaxWaitMs:  1000,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 500 Internal Server Error, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 50001 {
		t.Errorf("Expected error code 50001, got %d", restErr.Code)
	}
}

func TestHTTP500OperationTimeout(t *testing.T) {
	errorResp := rest.Error{
		Code:    50002,
		Message: "Operation timed out",
	}
	server := createMockServer(500, errorResp)
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        0,
		RetriesWaitMs:     100,
		RetriesMaxWaitMs:  1000,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 500 Operation Timeout, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 50002 {
		t.Errorf("Expected error code 50002, got %d", restErr.Code)
	}
}

func TestHTTP500ForwardingError(t *testing.T) {
	errorResp := rest.Error{
		Code:    50003,
		Message: "Error while forwarding the request to the primary",
	}
	server := createMockServer(500, errorResp)
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        0,
		RetriesWaitMs:     100,
		RetriesMaxWaitMs:  1000,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 500 Forwarding Error, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 50003 {
		t.Errorf("Expected error code 50003, got %d", restErr.Code)
	}
}

func TestHTTP502BadGateway(t *testing.T) {
	errorResp := rest.Error{
		Code:    502,
		Message: "Bad Gateway",
	}
	server := createMockServer(502, errorResp)
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        0,
		RetriesWaitMs:     100,
		RetriesMaxWaitMs:  1000,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 502 Bad Gateway, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 502 {
		t.Errorf("Expected error code 502, got %d", restErr.Code)
	}
}

func TestHTTP503ServiceUnavailable(t *testing.T) {
	errorResp := rest.Error{
		Code:    503,
		Message: "Service Unavailable",
	}
	server := createMockServer(503, errorResp)
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        0,
		RetriesWaitMs:     100,
		RetriesMaxWaitMs:  1000,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error for 503 Service Unavailable, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Errorf("Expected rest.Error type, got %T", err)
	} else if restErr.Code != 503 {
		t.Errorf("Expected error code 503, got %d", restErr.Code)
	}
}

func TestNetworkTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(200)
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL:   server.URL,
		RequestTimeoutMs:    50,
		ConnectionTimeoutMs: 50,
		MaxRetries:          0,
		RetriesWaitMs:       100,
		RetriesMaxWaitMs:    1000,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected timeout error, got nil")
	}

	if !strings.Contains(err.Error(), "timeout") && !strings.Contains(err.Error(), "deadline") {
		t.Errorf("Expected timeout-related error, got: %v", err)
	}
}

func TestRetryOnTransientFailure(t *testing.T) {
	var requestCount int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		if count < 3 {
			w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
			w.WriteHeader(503)
			json.NewEncoder(w).Encode(rest.Error{Code: 503, Message: "Service Unavailable"})
			return
		}
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode([]string{"subject1", "subject2"})
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        3,
		RetriesWaitMs:     10,
		RetriesMaxWaitMs:  100,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response []string
	err = rs.HandleRequest(request, &response)

	if err != nil {
		t.Errorf("Expected success after retries, got error: %v", err)
	}

	if atomic.LoadInt32(&requestCount) < 3 {
		t.Errorf("Expected at least 3 requests (2 failures + 1 success), got %d", requestCount)
	}
}

func TestRetryExhausted(t *testing.T) {
	var requestCount int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requestCount, 1)
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(503)
		json.NewEncoder(w).Encode(rest.Error{Code: 503, Message: "Service Unavailable"})
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        2,
		RetriesWaitMs:     10,
		RetriesMaxWaitMs:  100,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected error after retries exhausted, got nil")
	}

	expectedRequests := int32(3)
	actualRequests := atomic.LoadInt32(&requestCount)
	if actualRequests != expectedRequests {
		t.Errorf("Expected %d requests (1 initial + 2 retries), got %d", expectedRequests, actualRequests)
	}
}

func TestRetryOn408RequestTimeout(t *testing.T) {
	var requestCount int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		if count < 2 {
			w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
			w.WriteHeader(408)
			json.NewEncoder(w).Encode(rest.Error{Code: 408, Message: "Request Timeout"})
			return
		}
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode([]string{"subject1"})
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        2,
		RetriesWaitMs:     10,
		RetriesMaxWaitMs:  100,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response []string
	err = rs.HandleRequest(request, &response)

	if err != nil {
		t.Errorf("Expected success after retry on 408, got error: %v", err)
	}
}

func TestRetryOn429TooManyRequests(t *testing.T) {
	var requestCount int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		if count < 2 {
			w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
			w.WriteHeader(429)
			json.NewEncoder(w).Encode(rest.Error{Code: 429, Message: "Too Many Requests"})
			return
		}
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode([]string{"subject1"})
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        2,
		RetriesWaitMs:     10,
		RetriesMaxWaitMs:  100,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response []string
	err = rs.HandleRequest(request, &response)

	if err != nil {
		t.Errorf("Expected success after retry on 429, got error: %v", err)
	}
}

func TestRetryOn504GatewayTimeout(t *testing.T) {
	var requestCount int32

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&requestCount, 1)
		if count < 2 {
			w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
			w.WriteHeader(504)
			json.NewEncoder(w).Encode(rest.Error{Code: 504, Message: "Gateway Timeout"})
			return
		}
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode([]string{"subject1"})
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        2,
		RetriesWaitMs:     10,
		RetriesMaxWaitMs:  100,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response []string
	err = rs.HandleRequest(request, &response)

	if err != nil {
		t.Errorf("Expected success after retry on 504, got error: %v", err)
	}
}

func TestNoRetryOn4xxErrors(t *testing.T) {
	testCases := []struct {
		statusCode int
		errorCode  int
		name       string
	}{
		{400, 400, "BadRequest"},
		{401, 401, "Unauthorized"},
		{403, 403, "Forbidden"},
		{404, 40401, "NotFound"},
		{409, 409, "Conflict"},
		{422, 42201, "UnprocessableEntity"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var requestCount int32

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&requestCount, 1)
				w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
				w.WriteHeader(tc.statusCode)
				json.NewEncoder(w).Encode(rest.Error{Code: tc.errorCode, Message: "Error"})
			}))
			defer server.Close()

			config := &ClientConfig{
				SchemaRegistryURL: server.URL,
				RequestTimeoutMs:  5000,
				MaxRetries:        3,
				RetriesWaitMs:     10,
				RetriesMaxWaitMs:  100,
			}
			rs, err := NewRestService(config)
			if err != nil {
				t.Fatalf("Failed to create rest service: %v", err)
			}

			request := NewRequest("GET", "/subjects", nil)
			var response interface{}
			err = rs.HandleRequest(request, &response)

			if err == nil {
				t.Error("Expected error, got nil")
			}

			if atomic.LoadInt32(&requestCount) != 1 {
				t.Errorf("Expected exactly 1 request (no retries for %d), got %d", tc.statusCode, requestCount)
			}
		})
	}
}

func TestMultipleURLFailover(t *testing.T) {
	var server1Count, server2Count int32

	server1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&server1Count, 1)
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(503)
		json.NewEncoder(w).Encode(rest.Error{Code: 503, Message: "Service Unavailable"})
	}))
	defer server1.Close()

	server2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&server2Count, 1)
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode([]string{"subject1"})
	}))
	defer server2.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server1.URL + "," + server2.URL,
		RequestTimeoutMs:  5000,
		MaxRetries:        2,
		RetriesWaitMs:     10,
		RetriesMaxWaitMs:  100,
	}
	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response []string
	err = rs.HandleRequest(request, &response)

	if err != nil {
		t.Errorf("Expected success with failover, got error: %v", err)
	}

	if atomic.LoadInt32(&server1Count) == 0 {
		t.Error("Expected server1 to be called at least once")
	}
	if atomic.LoadInt32(&server2Count) == 0 {
		t.Error("Expected server2 to be called after server1 failure")
	}
}

func TestIsRetriableFunction(t *testing.T) {
	retriableCodes := []int{408, 429, 500, 502, 503, 504}
	nonRetriableCodes := []int{200, 201, 400, 401, 403, 404, 409, 422}

	for _, code := range retriableCodes {
		if !isRetriable(code) {
			t.Errorf("Expected status code %d to be retriable", code)
		}
	}

	for _, code := range nonRetriableCodes {
		if isRetriable(code) {
			t.Errorf("Expected status code %d to not be retriable", code)
		}
	}
}

func TestIsSuccessFunction(t *testing.T) {
	successCodes := []int{200, 201, 202, 204, 299}
	failureCodes := []int{199, 300, 400, 500}

	for _, code := range successCodes {
		if !isSuccess(code) {
			t.Errorf("Expected status code %d to be success", code)
		}
	}

	for _, code := range failureCodes {
		if isSuccess(code) {
			t.Errorf("Expected status code %d to not be success", code)
		}
	}
}

type FailingTokenFetcher struct {
	failCount    int
	maxFailures  int
	successToken string
}

func (f *FailingTokenFetcher) Token(ctx context.Context) (*oauth2.Token, error) {
	f.failCount++
	if f.failCount <= f.maxFailures {
		return nil, errors.New("token fetch failed: connection refused")
	}
	return &oauth2.Token{
		AccessToken: f.successToken,
		TokenType:   "Bearer",
		Expiry:      time.Now().Add(time.Hour),
	}, nil
}

func TestAuthTokenGenerationRetry(t *testing.T) {
	fetcher := &FailingTokenFetcher{
		maxFailures:  2,
		successToken: "success-token",
	}

	provider := NewBearerTokenAuthenticationHeaderProvider(
		"pool-id",
		"cluster-id",
		fetcher,
		3,
		10,
		100,
	)

	token, err := provider.GetToken()
	if err != nil {
		t.Errorf("Expected success after retries, got error: %v", err)
	}

	if token != "success-token" {
		t.Errorf("Expected token 'success-token', got '%s'", token)
	}

	if fetcher.failCount != 3 {
		t.Errorf("Expected 3 attempts (2 failures + 1 success), got %d", fetcher.failCount)
	}
}

func TestAuthTokenGenerationExhausted(t *testing.T) {
	fetcher := &FailingTokenFetcher{
		maxFailures:  10,
		successToken: "success-token",
	}

	provider := NewBearerTokenAuthenticationHeaderProvider(
		"pool-id",
		"cluster-id",
		fetcher,
		2,
		10,
		100,
	)

	_, err := provider.GetToken()
	if err == nil {
		t.Error("Expected error after retries exhausted, got nil")
	}

	if fetcher.failCount != 3 {
		t.Errorf("Expected 3 attempts (1 initial + 2 retries), got %d", fetcher.failCount)
	}
}

type ExpiredTokenFetcher struct {
	callCount int
}

func (f *ExpiredTokenFetcher) Token(ctx context.Context) (*oauth2.Token, error) {
	f.callCount++
	return &oauth2.Token{
		AccessToken: fmt.Sprintf("token-%d", f.callCount),
		TokenType:   "Bearer",
		Expiry:      time.Now().Add(100 * time.Millisecond),
	}, nil
}

func TestAuthTokenExpiration(t *testing.T) {
	fetcher := &ExpiredTokenFetcher{}

	provider := NewBearerTokenAuthenticationHeaderProvider(
		"pool-id",
		"cluster-id",
		fetcher,
		3,
		10,
		100,
	)

	token1, err := provider.GetToken()
	if err != nil {
		t.Fatalf("Failed to get first token: %v", err)
	}

	if token1 != "token-1" {
		t.Errorf("Expected first token 'token-1', got '%s'", token1)
	}

	time.Sleep(150 * time.Millisecond)

	token2, err := provider.GetToken()
	if err != nil {
		t.Fatalf("Failed to get second token: %v", err)
	}

	if token2 != "token-2" {
		t.Errorf("Expected second token 'token-2', got '%s'", token2)
	}

	if fetcher.callCount != 2 {
		t.Errorf("Expected 2 token fetches, got %d", fetcher.callCount)
	}
}

func TestAuthTokenCaching(t *testing.T) {
	fetcher := &ExpiredTokenFetcher{}

	provider := NewBearerTokenAuthenticationHeaderProvider(
		"pool-id",
		"cluster-id",
		fetcher,
		3,
		10,
		100,
	)

	provider.token = &oauth2.Token{
		AccessToken: "cached-token",
		TokenType:   "Bearer",
		Expiry:      time.Now().Add(time.Hour),
	}
	provider.expiry = time.Now().Add(time.Hour)

	token, err := provider.GetToken()
	if err != nil {
		t.Fatalf("Failed to get cached token: %v", err)
	}

	if token != "cached-token" {
		t.Errorf("Expected cached token 'cached-token', got '%s'", token)
	}

	if fetcher.callCount != 0 {
		t.Errorf("Expected no token fetches for cached token, got %d", fetcher.callCount)
	}
}

type ErrorAuthHeaderProvider struct {
	err error
}

func (p *ErrorAuthHeaderProvider) GetAuthenticationHeader() (string, error) {
	return "", p.err
}

func (p *ErrorAuthHeaderProvider) GetIdentityPoolID() (string, error) {
	return "", nil
}

func (p *ErrorAuthHeaderProvider) GetLogicalCluster() (string, error) {
	return "", nil
}

func TestSetAuthenticationHeadersError(t *testing.T) {
	provider := &ErrorAuthHeaderProvider{
		err: errors.New("authentication failed: token expired"),
	}

	headers := http.Header{}
	err := SetAuthenticationHeaders(provider, &headers)

	if err == nil {
		t.Error("Expected error from authentication header provider, got nil")
	}

	if !strings.Contains(err.Error(), "token expired") {
		t.Errorf("Expected error message to contain 'token expired', got: %v", err)
	}
}

func TestSchemaCompatibilityCheckFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"is_compatible": false,
			"messages":      []string{"Incompatible change: field 'id' type changed from 'string' to 'int'"},
		})
	}))
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("POST", "/compatibility/subjects/test-subject/versions/latest", map[string]string{"schema": "{}"})
	var response map[string]interface{}
	err = rs.HandleRequest(request, &response)

	if err != nil {
		t.Errorf("Expected successful response for compatibility check, got error: %v", err)
	}

	isCompatible, ok := response["is_compatible"].(bool)
	if !ok || isCompatible {
		t.Error("Expected is_compatible to be false")
	}
}

func TestInvalidJSONResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(200)
		w.Write([]byte("invalid json {"))
	}))
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("GET", "/subjects", nil)
	var response []string
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Error("Expected JSON parsing error, got nil")
	}
}

func TestEmptyResponseBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(204)
	}))
	defer server.Close()

	rs, err := createRestServiceWithURL(server.URL)
	if err != nil {
		t.Fatalf("Failed to create rest service: %v", err)
	}

	request := NewRequest("DELETE", "/subjects/test-subject", nil)
	var response interface{}
	err = rs.HandleRequest(request, &response)

	if err != nil && !strings.Contains(err.Error(), "EOF") {
		t.Errorf("Unexpected error for empty response: %v", err)
	}
}
