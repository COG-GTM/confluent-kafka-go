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
	"crypto/tls"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/rest"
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

func TestIsJSONContentType(t *testing.T) {
	tests := []struct {
		contentType string
		expected    bool
	}{
		{"application/json", true},
		{"application/json; charset=utf-8", true},
		{"application/vnd.schemaregistry.v1+json", true},
		{"application/vnd.schemaregistry+json", true},
		{"text/html", false},
		{"text/html; charset=utf-8", false},
		{"text/plain", false},
		{"", false},
	}

	for _, tt := range tests {
		t.Run(tt.contentType, func(t *testing.T) {
			result := isJSONContentType(tt.contentType)
			if result != tt.expected {
				t.Errorf("isJSONContentType(%q) = %v, expected %v", tt.contentType, result, tt.expected)
			}
		})
	}
}

func TestCreateHTTPError(t *testing.T) {
	tests := []struct {
		name           string
		statusCode     int
		body           []byte
		expectedCode   int
		expectedSubstr string
	}{
		{
			name:           "401 Unauthorized with HTML body",
			statusCode:     401,
			body:           []byte("<html><body>Unauthorized</body></html>"),
			expectedCode:   401,
			expectedSubstr: "Unauthorized",
		},
		{
			name:           "403 Forbidden with empty body",
			statusCode:     403,
			body:           []byte(""),
			expectedCode:   403,
			expectedSubstr: "Forbidden",
		},
		{
			name:           "500 Internal Server Error with long body",
			statusCode:     500,
			body:           []byte(strings.Repeat("x", 600)),
			expectedCode:   500,
			expectedSubstr: "...",
		},
		{
			name:           "Unknown status code",
			statusCode:     999,
			body:           []byte("error"),
			expectedCode:   999,
			expectedSubstr: "Unknown error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := createHTTPError(tt.statusCode, tt.body)
			if err.Code != tt.expectedCode {
				t.Errorf("createHTTPError() code = %d, expected %d", err.Code, tt.expectedCode)
			}
			if !strings.Contains(err.Message, tt.expectedSubstr) {
				t.Errorf("createHTTPError() message = %q, expected to contain %q", err.Message, tt.expectedSubstr)
			}
		})
	}
}

func TestHandleRequestWithHTMLErrorResponse(t *testing.T) {
	// Create a test server that returns HTML for 401 Unauthorized
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("<html><body><h1>401 Unauthorized</h1><p>Please login</p></body></html>"))
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
	}

	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create RestService: %v", err)
	}

	var response interface{}
	request := NewRequest("GET", "/subjects", nil)
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Fatal("Expected error, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Fatalf("Expected *rest.Error, got %T: %v", err, err)
	}

	if restErr.Code != 401 {
		t.Errorf("Expected error code 401, got %d", restErr.Code)
	}

	if !strings.Contains(restErr.Message, "Unauthorized") {
		t.Errorf("Expected error message to contain 'Unauthorized', got %q", restErr.Message)
	}

	// Verify the error message does NOT contain the JSON parsing error
	if strings.Contains(restErr.Message, "invalid character") {
		t.Errorf("Error message should not contain JSON parsing error, got %q", restErr.Message)
	}
}

func TestHandleRequestWithJSONErrorResponse(t *testing.T) {
	// Create a test server that returns proper JSON error
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"error_code": 40401, "message": "Subject not found"}`))
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
	}

	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create RestService: %v", err)
	}

	var response interface{}
	request := NewRequest("GET", "/subjects/test", nil)
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Fatal("Expected error, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Fatalf("Expected *rest.Error, got %T: %v", err, err)
	}

	if restErr.Code != 40401 {
		t.Errorf("Expected error code 40401, got %d", restErr.Code)
	}

	if restErr.Message != "Subject not found" {
		t.Errorf("Expected error message 'Subject not found', got %q", restErr.Message)
	}
}

func TestHandleRequestWithInvalidJSONErrorResponse(t *testing.T) {
	// Create a test server that returns invalid JSON with JSON content type
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		w.Write([]byte("This is not valid JSON"))
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
	}

	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create RestService: %v", err)
	}

	var response interface{}
	request := NewRequest("GET", "/subjects", nil)
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Fatal("Expected error, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Fatalf("Expected *rest.Error, got %T: %v", err, err)
	}

	if restErr.Code != 403 {
		t.Errorf("Expected error code 403, got %d", restErr.Code)
	}

	if !strings.Contains(restErr.Message, "Forbidden") {
		t.Errorf("Expected error message to contain 'Forbidden', got %q", restErr.Message)
	}
}

func TestHandleRequestWithSchemaRegistryContentType(t *testing.T) {
	// Create a test server that returns proper Schema Registry error with vnd content type
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		w.WriteHeader(http.StatusConflict)
		w.Write([]byte(`{"error_code": 409, "message": "Schema already exists"}`))
	}))
	defer server.Close()

	config := &ClientConfig{
		SchemaRegistryURL: server.URL,
	}

	rs, err := NewRestService(config)
	if err != nil {
		t.Fatalf("Failed to create RestService: %v", err)
	}

	var response interface{}
	request := NewRequest("POST", "/subjects/test/versions", nil)
	err = rs.HandleRequest(request, &response)

	if err == nil {
		t.Fatal("Expected error, got nil")
	}

	restErr, ok := err.(*rest.Error)
	if !ok {
		t.Fatalf("Expected *rest.Error, got %T: %v", err, err)
	}

	if restErr.Code != 409 {
		t.Errorf("Expected error code 409, got %d", restErr.Code)
	}

	if restErr.Message != "Schema already exists" {
		t.Errorf("Expected error message 'Schema already exists', got %q", restErr.Message)
	}
}
