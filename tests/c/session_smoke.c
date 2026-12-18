/*
 * Copyright (c) 2026 Databricks, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * C ABI smoke test — links the kernel cdylib and exercises the parts of
 * the surface that need no live warehouse: config lifecycle, null-handle
 * guards, and the error-reporting path. A connection error against an
 * unreachable host proves the open path marshals config, drives the
 * runtime, and routes a typed error back through `kernel_get_last_error`.
 *
 * Build / run (see the CMake/CI wiring in A6):
 *   cc -I include tests/c/session_smoke.c -L target/debug \
 *      -ldatabricks_sql_kernel -o session_smoke && ./session_smoke
 */

#include <assert.h>
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include "databricks_kernel.h"

static int failures = 0;

#define CHECK(cond, msg)                                       \
  do {                                                         \
    if (!(cond)) {                                             \
      fprintf(stderr, "FAIL: %s (%s:%d)\n", msg, __FILE__, __LINE__); \
      failures++;                                              \
    } else {                                                   \
      fprintf(stderr, "ok: %s\n", msg);                        \
    }                                                          \
  } while (0)

/* Config new → set warehouse + PAT → free, with no open. */
static void test_config_lifecycle(void) {
  KernelSessionConfig* config = NULL;
  KernelStatusCode rc = kernel_session_config_new(&config);
  CHECK(rc == KernelStatusCode_Success, "config_new succeeds");
  CHECK(config != NULL, "config_new writes a non-null handle");

  rc = kernel_session_config_set_warehouse(config, "https://example.databricks.com", "wh123");
  CHECK(rc == KernelStatusCode_Success, "set_warehouse succeeds");

  rc = kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");
  CHECK(rc == KernelStatusCode_Success, "set_auth_pat succeeds");

  rc = kernel_session_config_set_session_conf(config, "ANSI_MODE", "true");
  CHECK(rc == KernelStatusCode_Success, "set_session_conf succeeds");

  kernel_session_config_free(config);
  CHECK(1, "config_free does not crash");
}

/* Null handles must return InvalidArgument, not crash. */
static void test_null_guards(void) {
  KernelStatusCode rc = kernel_session_config_new(NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "config_new(NULL) → InvalidArgument");

  rc = kernel_session_close(NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "session_close(NULL) → InvalidArgument");

  rc = kernel_statement_close(NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "statement_close(NULL) → InvalidArgument");

  rc = kernel_statement_set_query_tags(NULL, "team:eng");
  CHECK(rc == KernelStatusCode_InvalidArgument, "statement_set_query_tags(NULL) → InvalidArgument");
  rc = kernel_statement_set_volume_allowed_paths(NULL, "[]");
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "statement_set_volume_allowed_paths(NULL) → InvalidArgument");
  CHECK(kernel_get_last_error_code() == NULL && kernel_get_last_error_local_os_error() == 0 &&
            kernel_get_last_error_local_path() == NULL,
        "last error without a code or local file carries none");
  bool marked = true;
  rc = kernel_executed_statement_is_volume_operation(NULL, &marked);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "executed_statement_is_volume_operation(NULL) → InvalidArgument");
  rc = kernel_result_stream_is_volume_operation(NULL, &marked);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "result_stream_is_volume_operation(NULL) → InvalidArgument");
  rc = kernel_executed_async_statement_is_volume_operation(NULL, &marked);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "executed_async_statement_is_volume_operation(NULL) → InvalidArgument");
  kernel_executed_statement_t* exec = (kernel_executed_statement_t*)0x1;
  rc = kernel_statement_execute_with_timeout_ms(NULL, 1, &exec);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "statement_execute_with_timeout_ms(NULL) → InvalidArgument");
  CHECK(exec == NULL, "statement_execute_with_timeout_ms failure clears out");

  rc = kernel_result_stream_close(NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "result_stream_close(NULL) → InvalidArgument");

  KernelError err;
  memset(&err, 0, sizeof(err));
  bool present = kernel_get_last_error(&err);
  CHECK(present, "last error is populated after a null-guard failure");
  CHECK(err.code == KernelStatusCode_InvalidArgument, "last error code is InvalidArgument");
  CHECK(err.message != NULL && strlen(err.message) > 0, "last error carries a message");
}

/* Missing connection / auth → the open path reports InvalidArgument. */
static void test_open_requires_connection_and_auth(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  /* No connection, no auth set. */
  kernel_session_t* session = NULL;
  KernelStatusCode rc = kernel_session_open(config, &session);
  CHECK(rc == KernelStatusCode_InvalidArgument, "open without connection → InvalidArgument");
  CHECK(session == NULL, "session stays null on failed open");

  KernelError err;
  memset(&err, 0, sizeof(err));
  bool present = kernel_get_last_error(&err);
  CHECK(present, "open failure populates last error");
}

/* Open against an unreachable host → a transport/connection error code
 * (NOT Success), with the error surfaced via kernel_get_last_error. The
 * exact code depends on DNS/connect behaviour; we assert only that it
 * failed and produced a populated error, so the test stays hermetic. */
static void test_open_unreachable_host_errors(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  /* RFC 5737 TEST-NET-1: guaranteed non-routable. */
  (void)kernel_session_config_set_warehouse(config, "https://192.0.2.1", "wh123");
  (void)kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");

  kernel_session_t* session = NULL;
  KernelStatusCode rc = kernel_session_open(config, &session);
  CHECK(rc != KernelStatusCode_Success, "open against unreachable host fails");
  CHECK(session == NULL, "session stays null on failed open");

  KernelError err;
  memset(&err, 0, sizeof(err));
  bool present = kernel_get_last_error(&err);
  CHECK(present, "unreachable-host open populates last error");
  CHECK(err.message != NULL, "error has a message");
}

/* Host credentials callback. Session open asks for the auth headers before
 * any network I/O, so a failing or invalid callback fails open fast. */
typedef struct {
  int calls;
  int releases;
  const char* mode; /* "fail" or "crlf" */
  uint64_t call_context;
} ExternalProbe;

static int32_t probe_headers(void* user_data, uint64_t call_context, KernelAuthHeaders* headers) {
  ExternalProbe* probe = (ExternalProbe*)user_data;
  probe->calls++;
  probe->call_context = call_context;
  if (strcmp(probe->mode, "fail") == 0) {
    (void)kernel_auth_headers_set_error(headers, "probe provider says no");
    return 1;
  }
  (void)kernel_auth_headers_add(headers, "Authorization", "Bearer tok\r\nX-Injected: 1");
  return 0;
}

static int32_t probe_headers_legacy(void* user_data, KernelAuthHeaders* headers) {
  return probe_headers(user_data, 0, headers);
}

static void probe_release(void* user_data) { ((ExternalProbe*)user_data)->releases++; }

static void test_auth_external_setter(void) {
  KernelSessionConfig* config = NULL;
  ExternalProbe probe = {0, 0, "fail", 0};

  /* Rejected calls never take ownership of user_data. */
  KernelStatusCode rc = kernel_session_config_set_auth_external(NULL, probe_headers_legacy,
                                                                probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_auth_external(NULL cfg) → InvalidArgument");
  (void)kernel_session_config_new(&config);
  rc = kernel_session_config_set_auth_external(config, NULL, probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_auth_external(NULL callback) → InvalidArgument");
  CHECK(probe.releases == 0, "rejected set_auth_external does not release user_data");

  /* Replacing the callback releases it exactly once. */
  rc = kernel_session_config_set_auth_external(config, probe_headers_legacy, probe_release, &probe);
  CHECK(rc == KernelStatusCode_Success, "set_auth_external succeeds");
  rc = kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");
  CHECK(probe.releases == 1, "a later set_auth_* releases the callback once");
  kernel_session_config_free(config);
  CHECK(probe.releases == 1 && probe.calls == 0, "replaced callback is never called");

  /* The context-aware setter has the same ownership rules. */
  probe.releases = 0;
  rc = kernel_session_config_set_auth_external_with_context(NULL, probe_headers, probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument, "context setter rejects NULL config");
  (void)kernel_session_config_new(&config);
  rc = kernel_session_config_set_auth_external_with_context(config, NULL, probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument, "context setter rejects NULL callback");
  CHECK(probe.releases == 0, "rejected context registrations retain user_data");
  rc = kernel_session_config_set_auth_external_with_context(config, probe_headers, probe_release, &probe);
  CHECK(rc == KernelStatusCode_Success, "context setter succeeds");
  rc = kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");
  CHECK(probe.releases == 1, "replacing context callback releases once");
  kernel_session_config_free(config);
  CHECK(probe.releases == 1, "replaced context callback is not released again");

  /* Federation can be enabled with either setter without taking ownership twice. */
  for (int context = 0; context < 2; context++) {
    probe.releases = 0;
    (void)kernel_session_config_new(&config);
    rc = kernel_session_config_set_auth_external_federation(config, NULL);
    CHECK(rc == KernelStatusCode_InvalidArgument, "federation requires external auth");
    rc = context ? kernel_session_config_set_auth_external_with_context(config, probe_headers, probe_release, &probe)
                 : kernel_session_config_set_auth_external(config, probe_headers_legacy, probe_release, &probe);
    CHECK(rc == KernelStatusCode_Success, "external registration succeeds");
    rc = kernel_session_config_set_auth_external_federation(config, NULL);
    CHECK(rc == KernelStatusCode_Success, "federation accepts NULL client ID");
    rc = kernel_session_config_set_auth_external_federation(config, "");
    CHECK(rc == KernelStatusCode_Success, "federation accepts empty client ID");
    rc = kernel_session_config_set_auth_external_federation(config, "client-id");
    CHECK(rc == KernelStatusCode_Success, "federation accepts client ID");
    CHECK(probe.releases == 0, "enabling federation retains callback ownership");
    kernel_session_config_free(config);
    CHECK(probe.releases == 1, "federated callback is released exactly once");
  }

  /* A failing callback fails open with its message, once, without retry. */
  config = NULL;
  probe.releases = 0;
  (void)kernel_session_config_new(&config);
  (void)kernel_session_config_set_warehouse(config, "https://192.0.2.1", "wh123");
  (void)kernel_session_config_set_auth_external_with_context(config, probe_headers, probe_release, &probe);
  kernel_session_t* session = NULL;
  kernel_set_call_context(42);
  rc = kernel_session_open(config, &session);
  kernel_set_call_context(0);
  CHECK(probe.call_context == 42, "callback receives the call context");
  CHECK(rc == KernelStatusCode_Unauthenticated, "failing callback → Unauthenticated");
  CHECK(session == NULL, "session stays null when the callback fails");
  KernelError err;
  memset(&err, 0, sizeof(err));
  CHECK(kernel_get_last_error(&err) && err.message != NULL &&
            strstr(err.message, "probe provider says no") != NULL,
        "open error carries the callback's message");
  CHECK(probe.calls == 1, "failing callback is called once (fail fast, no retry)");
  CHECK(probe.releases == 1, "failed open releases user_data once");

  /* A header value with CR/LF is rejected and never echoed. */
  config = NULL;
  probe = (ExternalProbe){0, 0, "crlf", 999};
  (void)kernel_session_config_new(&config);
  (void)kernel_session_config_set_warehouse(config, "https://192.0.2.1", "wh123");
  (void)kernel_session_config_set_auth_external_with_context(config, probe_headers, probe_release, &probe);
  rc = kernel_session_open(config, &session);
  CHECK(rc == KernelStatusCode_Unauthenticated, "CR/LF header value → Unauthenticated");
  CHECK(probe.call_context == 0, "reset call context defaults to zero");
  memset(&err, 0, sizeof(err));
  CHECK(kernel_get_last_error(&err) && err.message != NULL &&
            strstr(err.message, "X-Injected") == NULL,
        "CR/LF rejection does not echo the value");
  CHECK(probe.releases == 1, "CR/LF failure releases user_data once");

  /* A host built against the released two-argument ABI still receives headers. */
  config = NULL;
  probe = (ExternalProbe){0, 0, "fail", 999};
  (void)kernel_session_config_new(&config);
  (void)kernel_session_config_set_warehouse(config, "https://192.0.2.1", "wh123");
  (void)kernel_session_config_set_auth_external(config, probe_headers_legacy, probe_release, &probe);
  kernel_set_call_context(43);
  rc = kernel_session_open(config, &session);
  kernel_set_call_context(0);
  CHECK(rc == KernelStatusCode_Unauthenticated, "legacy callback failure propagates");
  memset(&err, 0, sizeof(err));
  CHECK(kernel_get_last_error(&err) && err.message != NULL &&
            strstr(err.message, "probe provider says no") != NULL,
        "legacy callback receives a valid headers pointer");
  CHECK(probe.calls == 1 && probe.releases == 1, "legacy callback runs and releases once");

  rc = kernel_auth_headers_add(NULL, "Authorization", "Bearer x");
  CHECK(rc == KernelStatusCode_InvalidArgument, "auth_headers_add(NULL) → InvalidArgument");
}

/* http_path + M2M setters accept valid input. */
static void test_http_path_and_m2m_setters(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  KernelStatusCode rc =
      kernel_session_config_set_http_path(config, "https://example.databricks.com",
                                          "/sql/1.0/warehouses/abc123");
  CHECK(rc == KernelStatusCode_Success, "set_http_path succeeds");
  rc = kernel_session_config_set_auth_m2m(config, "client-id", "client-secret");
  CHECK(rc == KernelStatusCode_Success, "set_auth_m2m succeeds");
  /* Azure SP M2M rides generic M2M: point the token exchange at the Entra
   * endpoint and request the Azure Databricks resource scope. */
  rc = kernel_session_config_set_oauth_token_endpoint(
      config, "https://login.microsoftonline.com/tenant/oauth2/v2.0/token");
  CHECK(rc == KernelStatusCode_Success, "set_oauth_token_endpoint succeeds");
  rc = kernel_session_config_set_oauth_scopes(
      config, "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default");
  CHECK(rc == KernelStatusCode_Success, "set_oauth_scopes succeeds");
  kernel_session_config_free(config);
}

/* Connection port: set before the host, a host that cannot take a port is
 * rejected at set_warehouse (eager), the error never echoes the password, and
 * clearing the port (0) makes the same host acceptable again. */
static void test_port_setter(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);

  KernelStatusCode rc = kernel_session_config_set_port(config, 8443);
  CHECK(rc == KernelStatusCode_Success, "set_port before host succeeds");

  rc = kernel_session_config_set_warehouse(
      config, "https://user:s3cret@example.databricks.com", "wh123");
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_warehouse with credentials + port → InvalidArgument");

  KernelError err;
  memset(&err, 0, sizeof(err));
  CHECK(kernel_get_last_error(&err) && err.message != NULL,
        "port rejection populates last error");
  CHECK(err.message != NULL && strstr(err.message, "s3cret") == NULL,
        "port rejection message does not echo the password");

  rc = kernel_session_config_set_port(config, 0);
  CHECK(rc == KernelStatusCode_Success, "set_port(0) clears the port");
  rc = kernel_session_config_set_warehouse(
      config, "https://user:s3cret@example.databricks.com", "wh123");
  CHECK(rc == KernelStatusCode_Success, "set_warehouse with no port succeeds");

  rc = kernel_session_config_set_port(NULL, 8443);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_port(NULL cfg) → InvalidArgument");
  rc = kernel_session_config_set_port(config, 70000);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_port(70000) → InvalidArgument");
  rc = kernel_session_config_set_port(config, -1);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_port(-1) → InvalidArgument");

  kernel_session_config_free(config);
}

/* A null required string argument to a setter → InvalidArgument. */
static void test_setter_null_arg_rejected(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  KernelStatusCode rc = kernel_session_config_set_auth_pat(config, NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_auth_pat(NULL token) → InvalidArgument");
  kernel_session_config_free(config);
}

/* Proxy + TLS setters accept valid input. */
static void test_proxy_and_tls_setters(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  KernelStatusCode rc =
      kernel_session_config_set_proxy(config, "http://localhost:3128", "u", "p", "localhost");
  CHECK(rc == KernelStatusCode_Success, "set_proxy succeeds");
  rc = kernel_session_config_set_proxy(config, NULL, NULL, NULL, NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_proxy(NULL url) → InvalidArgument");

  const unsigned char pem[] = "-----BEGIN CERTIFICATE-----\n";
  rc = kernel_session_config_set_tls_trusted_certs(config, pem, sizeof(pem) - 1);
  CHECK(rc == KernelStatusCode_Success, "set_tls_trusted_certs succeeds");
  rc = kernel_session_config_set_tls_allow_self_signed(config, true);
  CHECK(rc == KernelStatusCode_Success, "set_tls_allow_self_signed succeeds");
  rc = kernel_session_config_set_tls_skip_hostname_verification(config, true);
  CHECK(rc == KernelStatusCode_Success, "set_tls_skip_hostname_verification succeeds");

  const unsigned char client_cert[] = "client-certificate";
  const unsigned char client_key[] = "client-private-key";
  rc = kernel_session_config_set_tls_client_certificate(
      config, client_cert, sizeof(client_cert) - 1, client_key, sizeof(client_key) - 1);
  CHECK(rc == KernelStatusCode_Success, "set_tls_client_certificate succeeds");
  rc = kernel_session_config_set_tls_client_certificate(
      config, NULL, 0, client_key, sizeof(client_key) - 1);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_tls_client_certificate(NULL cert) → InvalidArgument");
  rc = kernel_session_config_set_tls_client_certificate(
      config, client_cert, sizeof(client_cert) - 1, NULL, 0);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_tls_client_certificate(NULL key) → InvalidArgument");

  rc = kernel_session_config_set_request_timeout(config, 45000);
  CHECK(rc == KernelStatusCode_Success, "set_request_timeout (45s) succeeds");
  rc = kernel_session_config_set_request_timeout(config, 0);
  CHECK(rc == KernelStatusCode_Success, "set_request_timeout (default) succeeds");

  rc = kernel_session_config_set_max_connections(config, 64);
  CHECK(rc == KernelStatusCode_Success, "set_max_connections succeeds");
  rc = kernel_session_config_set_max_connections(config, 0);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_max_connections (zero) is rejected");

  /* Retry config: a valid range (incl. max_retries=0 to disable, overall
   * timeout 0 = keep default) succeeds; a non-zero overall timeout also
   * succeeds; a zero min_wait is rejected; an inverted range (max<min) is a
   * tuning typo that is corrected (max raised to min) with a warning, not
   * rejected — a backoff bound must not fail a host's connect. */
  rc = kernel_session_config_set_retry_config(config, 500, 30000, 0, 0);
  CHECK(rc == KernelStatusCode_Success, "set_retry_config (valid, disable, default budget) succeeds");
  rc = kernel_session_config_set_retry_config(config, 500, 30000, 3, 120000);
  CHECK(rc == KernelStatusCode_Success, "set_retry_config (valid, overall_timeout=120s) succeeds");
  rc = kernel_session_config_set_retry_config(config, 0, 1000, 3, 0);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_retry_config(min=0) → InvalidArgument");
  rc = kernel_session_config_set_retry_config(config, 5000, 1000, 3, 0);
  CHECK(rc == KernelStatusCode_Success, "set_retry_config(max<min) corrected, not rejected");

  kernel_session_config_free(config);
}

/* A socks5h:// proxy passes the scheme check and a dead one fails the open
 * at the SOCKS transport;
 * bare socks:// fails the open with an error that names the accepted schemes
 * and hides the userinfo. */
static void test_socks_proxy_url(void) {
  const char* urls[] = {"socks5h://127.0.0.1:1", "socks://user:s3cret@127.0.0.1:1"};
  for (int i = 0; i < 2; i++) {
    KernelSessionConfig* config = NULL;
    (void)kernel_session_config_new(&config);
    (void)kernel_session_config_set_warehouse(config, "https://example.databricks.com", "wh123");
    (void)kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");
    (void)kernel_session_config_set_retry_config(config, 1, 1, 0, 0);
    KernelStatusCode rc = kernel_session_config_set_proxy(config, urls[i], NULL, NULL, NULL);
    CHECK(rc == KernelStatusCode_Success, "set_proxy(socks URL) succeeds");

    kernel_session_t* session = NULL;
    rc = kernel_session_open(config, &session); /* consumes config */
    CHECK(rc != KernelStatusCode_Success && session == NULL, "open through a dead/invalid SOCKS proxy fails");
    KernelError err;
    memset(&err, 0, sizeof(err));
    CHECK(kernel_get_last_error(&err) && err.message != NULL, "SOCKS open failure populates last error");
    if (i == 1) {
      CHECK(err.message != NULL && strstr(err.message, "socks5h://") != NULL,
            "socks:// error names the accepted schemes");
      CHECK(err.message != NULL && strstr(err.message, "s3cret") == NULL,
            "socks:// error redacts the proxy userinfo");
    } else {
      CHECK(err.message != NULL && strstr(err.message, "error connecting to socks proxy") != NULL,
            "socks5h:// reaches the SOCKS transport and fails connecting to the dead proxy");
    }
  }
}

/* U2M + custom-header setters accept valid input; header requires args. */
static void test_u2m_and_header_setters(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);

  /* All U2M args optional — NULL client_id / 0 port / NULL scopes → kernel
   * defaults. This only populates the config; it does not open a session,
   * so no browser is launched. */
  KernelStatusCode rc = kernel_session_config_set_auth_u2m(config, NULL, 0, NULL);
  CHECK(rc == KernelStatusCode_Success, "set_auth_u2m (all defaults) succeeds");
  rc = kernel_session_config_set_auth_u2m(config, "my-client", 8020, "all-apis,offline_access");
  CHECK(rc == KernelStatusCode_Success, "set_auth_u2m (explicit) succeeds");

  rc = kernel_session_config_set_custom_header(config, "X-Trace-Id", "abc123");
  CHECK(rc == KernelStatusCode_Success, "set_custom_header succeeds");
  rc = kernel_session_config_set_sea_response_compression_enabled(config, true);
  CHECK(rc == KernelStatusCode_Success,
        "set_sea_response_compression_enabled succeeds");
  rc = kernel_session_config_set_custom_header(config, NULL, "v");
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_custom_header(NULL name) → InvalidArgument");
  rc = kernel_session_config_set_custom_header(config, "X-Foo", NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_custom_header(NULL value) → InvalidArgument");

  kernel_session_config_free(config);
}

static void test_identity_federation_client_id_setter(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  KernelStatusCode rc =
      kernel_session_config_set_identity_federation_client_id(config, "federation-client");
  CHECK(rc == KernelStatusCode_Success, "set_identity_federation_client_id succeeds");
  rc = kernel_session_config_set_identity_federation_client_id(config, NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_identity_federation_client_id(NULL) → InvalidArgument");
  kernel_session_config_free(config);
}

/* Client-conf setter accepts known keys, clamps, and rejects bad input. */
static void test_client_conf_setter(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);

  /* Known keys with valid values. */
  KernelStatusCode rc =
      kernel_session_config_set_client_conf(config, "cloudfetch_enabled", "false");
  CHECK(rc == KernelStatusCode_Success, "set_client_conf cloudfetch_enabled=false succeeds");
  rc = kernel_session_config_set_client_conf(config, "lz4_compression_enabled", "false");
  CHECK(rc == KernelStatusCode_Success, "set_client_conf lz4_compression_enabled=false succeeds");
  rc = kernel_session_config_set_client_conf(config, "cloudfetch_max_chunks_in_memory", "32");
  CHECK(rc == KernelStatusCode_Success, "set_client_conf max_chunks=32 succeeds");
  rc = kernel_session_config_set_client_conf(config, "complex_types_as_json", "true");
  CHECK(rc == KernelStatusCode_Success, "set_client_conf complex_types_as_json=true succeeds");
  /* An absurd max_chunks value is clamped (not rejected) to the ceiling. */
  rc = kernel_session_config_set_client_conf(config, "cloudfetch_max_chunks_in_memory", "1000000");
  CHECK(rc == KernelStatusCode_Success, "set_client_conf over-ceiling clamps, not fails");

  /* Unknown key → InvalidArgument. */
  rc = kernel_session_config_set_client_conf(config, "cloud_fetch_enabled", "false");
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_client_conf(unknown key) → InvalidArgument");
  /* A server session-conf key is not a client conf → rejected here. */
  rc = kernel_session_config_set_client_conf(config, "ANSI_MODE", "true");
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_client_conf(server key) → InvalidArgument");
  /* Unparseable bool → InvalidArgument. */
  rc = kernel_session_config_set_client_conf(config, "cloudfetch_enabled", "flase");
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_client_conf(bad bool) → InvalidArgument");

  kernel_session_config_free(config);

  /* Null handle / null args → InvalidArgument, no crash. */
  rc = kernel_session_config_set_client_conf(NULL, "cloudfetch_enabled", "false");
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_client_conf(NULL cfg) → InvalidArgument");
}

/* Geospatial support maps true to SRID+WKB and false to WKT / EWKT strings. */
static void test_enable_geospatial_support_setter(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);

  KernelStatusCode rc = kernel_session_config_set_enable_geospatial_support(config, true);
  CHECK(rc == KernelStatusCode_Success, "set_enable_geospatial_support(true) succeeds");
  rc = kernel_session_config_set_enable_geospatial_support(config, false);
  CHECK(rc == KernelStatusCode_Success, "set_enable_geospatial_support(false) succeeds");
  kernel_session_config_free(config);

  rc = kernel_session_config_set_enable_geospatial_support(NULL, true);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_enable_geospatial_support(NULL cfg) -> InvalidArgument");
}

/* TLS certificate-revocation setter: strict, accept-undetermined and off all
 * succeed; a null config is rejected. */
static void test_tls_certificate_revocation_setter(void) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  KernelStatusCode rc = kernel_session_config_set_tls_certificate_revocation(config, true, false);
  CHECK(rc == KernelStatusCode_Success, "set_tls_certificate_revocation(check, strict) succeeds");
  rc = kernel_session_config_set_tls_certificate_revocation(config, true, true);
  CHECK(rc == KernelStatusCode_Success,
        "set_tls_certificate_revocation(check, accept undetermined) succeeds");
  rc = kernel_session_config_set_tls_certificate_revocation(config, false, false);
  CHECK(rc == KernelStatusCode_Success, "set_tls_certificate_revocation(off) succeeds");
  kernel_session_config_free(config);

  rc = kernel_session_config_set_tls_certificate_revocation(NULL, true, false);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_tls_certificate_revocation(NULL cfg) -> InvalidArgument");
}

static void capture_log(const char* level, const char* target,
                        const char* message, void* user_data) {
  (void)level;
  (void)target;
  (void)message;
  (void)user_data;
}

/* Logging initialization is idempotent; callback registration rejects NULL. */
static void test_init_logging(void) {
  KernelStatusCode rc = kernel_init_logging_callback("WARN", NULL, NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "init_logging_callback(NULL callback) rejects invalid input");

  rc = kernel_init_logging("WARN", NULL);
  CHECK(rc == KernelStatusCode_Success, "init_logging(level, NULL file) succeeds");
  /* Second call is a no-op (subscriber already installed) but still Success. */
  rc = kernel_init_logging(NULL, NULL);
  CHECK(rc == KernelStatusCode_Success, "init_logging twice is safe");
  /* A callback initializer AFTER a file/stderr sink already won reports that
   * the callback was NOT installed (first initializer wins) rather than a
   * misleading Success, so a host never believes its callback is live. */
  rc = kernel_init_logging_callback(NULL, capture_log, NULL);
  CHECK(rc == KernelStatusCode_Internal,
        "init_logging_callback after file/stderr sink won → Internal (callback not installed)");
}

/* is_open null-guards its args. (The true→false behavior is covered by the
 * in-crate Rust test
 * `session::is_open_tests::is_open_flips_true_to_false_on_delete`, which can
 * reach the pub(crate) Session::is_open / initiate_delete the C ABI can't
 * observe after close.) */
static void test_is_open_null_guards(void) {
  bool open = true;
  KernelStatusCode rc = kernel_session_is_open(NULL, &open);
  CHECK(rc == KernelStatusCode_InvalidArgument, "is_open(NULL session) → InvalidArgument");
  /* A non-null-but-bogus session pointer is UB per the contract, so we only
   * exercise the null-out guard against a null session (checked first). */
  rc = kernel_session_is_open(NULL, NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "is_open(NULL, NULL) → InvalidArgument");
}

/* The async submit path is a deferred stub → InvalidArgument, no network. */
static void test_submit_stub_rejects(void) {
  kernel_executed_async_statement_t* out = NULL;
  /* A null statement is fine here — the stub rejects before touching it. */
  KernelStatusCode rc = kernel_statement_submit(NULL, &out);
  CHECK(rc == KernelStatusCode_InvalidArgument, "submit stub → InvalidArgument");
}

/* bind_* on a null statement handle → InvalidArgument, no crash. */
static void test_bind_null_handle_rejected(void) {
  KernelStatusCode rc = kernel_statement_bind_int64(NULL, 1, 42);
  CHECK(rc == KernelStatusCode_InvalidArgument, "bind_int64(NULL stmt) → InvalidArgument");
  rc = kernel_statement_bind_null(NULL, 1);
  CHECK(rc == KernelStatusCode_InvalidArgument, "bind_null(NULL stmt) → InvalidArgument");
  rc = kernel_statement_set_sql(NULL, "SELECT 1");
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_sql(NULL stmt) → InvalidArgument");
  rc = kernel_statement_bind_parameter(NULL, NULL, "BIGINT", "7");
  CHECK(rc == KernelStatusCode_InvalidArgument, "bind_parameter(NULL stmt) → InvalidArgument");
}

/* Executed-handle accessors on a null handle → sentinel + stored error, no crash. */
static void test_executed_null_handle_rejected(void) {
  const char* qid = kernel_executed_statement_query_id(NULL);
  CHECK(qid == NULL, "query_id(NULL exec) → NULL");
  int64_t n = kernel_executed_statement_num_modified_rows(NULL);
  CHECK(n == -1, "num_modified_rows(NULL exec) → -1");
}

/* Host HTTP callback. The callback serves CreateSession and DELETE itself, so a
 * session opens against an unroutable host with no network I/O. */
/* The counters are written on kernel threads (the callback and its release)
 * and read on the test thread, so they are atomic. */
typedef struct {
  atomic_int calls;
  atomic_int releases;
  const char* mode;     /* "serve", "fail" or "crlf" */
  atomic_int saw_create; /* CreateSession arrived with method, URL, auth, body and deadline */
} HttpProbe;

static int32_t probe_http(void* user_data, const KernelHttpRequest* request,
                          KernelHttpResponse* response) {
  HttpProbe* probe = (HttpProbe*)user_data;
  probe->calls++;
  if (strcmp(probe->mode, "fail") == 0) {
    (void)kernel_http_response_set_error(response, KernelHttpErrorKind_Tls,
                                         "probe transport says no");
    return 1;
  }
  const char* method = kernel_http_request_method(request);
  const char* url = kernel_http_request_url(request);
  size_t body_len = 0;
  const uint8_t* body = kernel_http_request_body(request, &body_len);
  int has_auth = 0;
  for (size_t i = 0; i < kernel_http_request_header_count(request); i++) {
    if (strcmp(kernel_http_request_header_name(request, i), "authorization") == 0 &&
        strcmp(kernel_http_request_header_value(request, i), "Bearer dapi-not-a-real-token") == 0) {
      has_auth = 1;
    }
  }
  const char* sessions = "/api/2.0/sql/warehouses/wh123/sessions";
  size_t url_len = strlen(url), suffix_len = strlen(sessions);
  if (strcmp(method, "POST") == 0 && url_len >= suffix_len &&
      strcmp(url + url_len - suffix_len, sessions) == 0) {
    probe->saw_create = has_auth && body != NULL && body_len > 0 &&
                        kernel_http_request_header_name(request, 1000) == NULL &&
                        kernel_http_request_timeout_ms(request) > 0;
    (void)kernel_http_response_set_status(response, 200);
    if (strcmp(probe->mode, "crlf") == 0) {
      (void)kernel_http_response_add_header(response, "x-probe", "a\r\nX-Injected: 1");
    }
    (void)kernel_http_response_add_header(response, "Content-Type", "application/json");
    const char* part1 = "{\"session_id\":";
    const char* part2 = "\"sess-c\"}";
    (void)kernel_http_response_write_body(response, (const uint8_t*)part1, strlen(part1));
    (void)kernel_http_response_write_body(response, (const uint8_t*)part2, strlen(part2));
    return 0;
  }
  (void)kernel_http_response_set_status(response, 200);
  (void)kernel_http_response_write_body(response, (const uint8_t*)"{}", 2);
  return 0;
}

static void http_probe_release(void* user_data) { ((HttpProbe*)user_data)->releases++; }

static void wait_for_release(HttpProbe* probe) {
  struct timespec pause = {0, 20 * 1000 * 1000};
  for (int i = 0; i < 250 && probe->releases == 0; i++) {
    nanosleep(&pause, NULL);
  }
}

static KernelSessionConfig* http_probe_config(HttpProbe* probe) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  (void)kernel_session_config_set_warehouse(config, "https://192.0.2.1", "wh123");
  (void)kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");
  KernelStatusCode rc =
      kernel_session_config_set_http_callback(config, probe_http, http_probe_release, probe);
  CHECK(rc == KernelStatusCode_Success, "set_http_callback succeeds");
  return config;
}

static void test_http_callback(void) {
  KernelSessionConfig* config = NULL;
  HttpProbe probe = {0, 0, "serve", 0};

  /* Rejected calls never take ownership of user_data. */
  KernelStatusCode rc =
      kernel_session_config_set_http_callback(NULL, probe_http, http_probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_http_callback(NULL cfg) → InvalidArgument");
  (void)kernel_session_config_new(&config);
  rc = kernel_session_config_set_http_callback(config, NULL, http_probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_http_callback(NULL callback) → InvalidArgument");
  CHECK(probe.releases == 0, "rejected set_http_callback does not release user_data");

  /* Replacing the callback releases it once; freeing the config releases the new one. */
  HttpProbe second = {0, 0, "serve", 0};
  (void)kernel_session_config_set_http_callback(config, probe_http, http_probe_release, &probe);
  rc = kernel_session_config_set_http_callback(config, probe_http, http_probe_release, &second);
  CHECK(rc == KernelStatusCode_Success && probe.releases == 1,
        "a later set_http_callback releases the previous user_data once");
  kernel_session_config_free(config);
  CHECK(second.releases == 1 && probe.releases == 1 && probe.calls + second.calls == 0,
        "freeing an unopened config releases once, with no call");

  /* A session opens through the callback against an unroutable host. */
  probe = (HttpProbe){0, 0, "serve", 0};
  kernel_session_t* session = NULL;
  rc = kernel_session_open(http_probe_config(&probe), &session);
  CHECK(rc == KernelStatusCode_Success && session != NULL,
        "session opens with every request served by the callback");
  CHECK(probe.saw_create, "CreateSession reached the callback with auth, body and a deadline");
  CHECK(probe.releases == 0, "user_data is kept while the session is open");
  if (session != NULL) {
    (void)kernel_session_close(session);
  }
  wait_for_release(&probe);
  CHECK(probe.releases == 1, "closing the session releases user_data once");

  /* A failing callback fails the open with its message, once, without retry. */
  probe = (HttpProbe){0, 0, "fail", 0};
  session = NULL;
  rc = kernel_session_open(http_probe_config(&probe), &session);
  CHECK(rc == KernelStatusCode_NetworkError && session == NULL,
        "failing callback → NetworkError");
  KernelError err;
  memset(&err, 0, sizeof(err));
  CHECK(kernel_get_last_error(&err) && err.message != NULL &&
            strstr(err.message, "probe transport says no") != NULL && !err.retryable,
        "open error carries the callback's message; TLS failures are not retryable");
  CHECK(probe.calls == 1, "a TLS failure is not retried");
  wait_for_release(&probe);
  CHECK(probe.releases == 1, "failed open releases user_data once");

  /* A response header with CR/LF fails the request and is never echoed. */
  probe = (HttpProbe){0, 0, "crlf", 0};
  session = NULL;
  rc = kernel_session_open(http_probe_config(&probe), &session);
  CHECK(rc != KernelStatusCode_Success && session == NULL, "CR/LF response header fails open");
  memset(&err, 0, sizeof(err));
  CHECK(kernel_get_last_error(&err) && err.message != NULL &&
            strstr(err.message, "invalid response") != NULL &&
            strstr(err.message, "X-Injected") == NULL,
        "CR/LF rejection names the invalid response without echoing the value");
  wait_for_release(&probe);
  CHECK(probe.releases == 1, "CR/LF failure releases user_data once");

  /* Accessors and setters are NULL- and bounds-checked. */
  CHECK(kernel_http_request_method(NULL) == NULL && kernel_http_request_url(NULL) == NULL &&
            kernel_http_request_header_count(NULL) == 0 &&
            kernel_http_request_header_name(NULL, 0) == NULL &&
            kernel_http_request_timeout_ms(NULL) == 0,
        "request accessors tolerate NULL");
  CHECK(kernel_http_response_set_status(NULL, 200) == KernelStatusCode_InvalidArgument,
        "response_set_status(NULL) → InvalidArgument");
}

/* Host proxy resolver. Loopback listeners that never accept: a connection the
 * kernel makes completes in the backlog and waits there, so the test sees which
 * listener the resolver routed it to. The requests then time out (1 s, no
 * retry). The counters are written on kernel threads and read on the test
 * thread, so they are atomic. */
typedef struct {
  atomic_int calls;
  atomic_int releases;
  char warehouse[80]; /* destination answered with `answer`; others refused */
  const char* answer; /* "direct" or a proxy URL */
} ResolverProbe;

static int32_t probe_resolve(void* user_data, const char* url, KernelProxyAnswer* answer) {
  ResolverProbe* probe = (ResolverProbe*)user_data;
  probe->calls++;
  if (strcmp(url, probe->warehouse) != 0) {
    return (int32_t)kernel_proxy_answer_set_refusal(answer, "probe allows the warehouse only");
  }
  if (strcmp(probe->answer, "direct") == 0) {
    return (int32_t)kernel_proxy_answer_set_direct(answer);
  }
  return (int32_t)kernel_proxy_answer_set_proxy(answer, probe->answer);
}

static void resolver_probe_release(void* user_data) { ((ResolverProbe*)user_data)->releases++; }

static void wait_for_resolver_release(ResolverProbe* probe) {
  struct timespec pause = {0, 20 * 1000 * 1000};
  for (int i = 0; i < 250 && probe->releases == 0; i++) {
    nanosleep(&pause, NULL);
  }
}

/* A listening loopback socket that never accepts; writes its port. */
static int idle_listener(int* port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t len = sizeof(addr);
  if (fd < 0 || bind(fd, (struct sockaddr*)&addr, sizeof(addr)) != 0 || listen(fd, 8) != 0 ||
      getsockname(fd, (struct sockaddr*)&addr, &len) != 0) {
    return -1;
  }
  *port = ntohs(addr.sin_port);
  return fd;
}

/* The first bytes of a connection waiting on `fd`, or "" when none is there. */
static void pending(int fd, char* out, size_t size) {
  out[0] = '\0';
  struct pollfd p = {fd, POLLIN, 0};
  if (poll(&p, 1, 1000) != 1) {
    return;
  }
  int conn = accept(fd, NULL, NULL);
  if (conn < 0) {
    return;
  }
  struct pollfd q = {conn, POLLIN, 0};
  ssize_t n = poll(&q, 1, 1000) == 1 ? read(conn, out, size - 1) : 0;
  out[n > 0 ? n : 0] = '\0';
  if (n <= 0) {
    strcpy(out, "(connected)");
  }
  close(conn);
}

static KernelStatusCode open_with_resolver(const char* host, ResolverProbe* probe) {
  KernelSessionConfig* config = NULL;
  (void)kernel_session_config_new(&config);
  (void)kernel_session_config_set_warehouse(config, host, "wh123");
  (void)kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");
  (void)kernel_session_config_set_request_timeout(config, 1000);
  (void)kernel_session_config_set_retry_config(config, 1, 1, 0, 0);
  KernelStatusCode rc =
      kernel_session_config_set_proxy_resolver(config, probe_resolve, resolver_probe_release, probe);
  CHECK(rc == KernelStatusCode_Success, "set_proxy_resolver succeeds");
  kernel_session_t* session = NULL;
  rc = kernel_session_open(config, &session);
  if (session != NULL) {
    (void)kernel_session_close(session);
  }
  wait_for_resolver_release(probe);
  return rc;
}

static void test_proxy_resolver(void) {
  /* Rejected calls never take ownership of user_data. */
  ResolverProbe probe = {0, 0, "", "direct"};
  KernelSessionConfig* config = NULL;
  KernelStatusCode rc =
      kernel_session_config_set_proxy_resolver(NULL, probe_resolve, resolver_probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_proxy_resolver(NULL cfg) → InvalidArgument");
  (void)kernel_session_config_new(&config);
  rc = kernel_session_config_set_proxy_resolver(config, NULL, resolver_probe_release, &probe);
  CHECK(rc == KernelStatusCode_InvalidArgument,
        "set_proxy_resolver(NULL callback) → InvalidArgument");
  CHECK(probe.releases == 0, "rejected set_proxy_resolver does not release user_data");
  (void)kernel_session_config_set_proxy_resolver(config, probe_resolve, resolver_probe_release,
                                                 &probe);
  kernel_session_config_free(config);
  CHECK(probe.releases == 1 && probe.calls == 0, "freeing an unopened config releases once");
  CHECK(kernel_proxy_answer_set_direct(NULL) == KernelStatusCode_InvalidArgument &&
            kernel_proxy_answer_set_refusal(NULL, "x") == KernelStatusCode_InvalidArgument,
        "answer setters reject a NULL answer");

  int warehouse_port = 0, proxy_port = 0;
  int warehouse = idle_listener(&warehouse_port);
  int proxy = idle_listener(&proxy_port);
  CHECK(warehouse >= 0 && proxy >= 0, "loopback listeners start");
  char host[64], buf[256], proxy_url[64], connect_line[64];
  snprintf(host, sizeof(host), "https://127.0.0.1:%d", warehouse_port);
  snprintf(proxy_url, sizeof(proxy_url), "http://127.0.0.1:%d", proxy_port);
  snprintf(connect_line, sizeof(connect_line), "CONNECT 127.0.0.1:%d ", warehouse_port);

  /* Direct for the loopback warehouse: the warehouse listener gets the connection. */
  probe = (ResolverProbe){0, 0, "", "direct"};
  snprintf(probe.warehouse, sizeof(probe.warehouse), "%s/", host);
  rc = open_with_resolver(host, &probe);
  CHECK(rc != KernelStatusCode_Success && probe.calls >= 1, "direct answer: open is attempted");
  pending(warehouse, buf, sizeof(buf));
  CHECK(buf[0] != '\0', "direct answer connects to the warehouse");
  pending(proxy, buf, sizeof(buf));
  CHECK(buf[0] == '\0', "direct answer sends nothing to the proxy");
  CHECK(probe.releases == 1, "failed open releases user_data once");

  /* A proxy answer: only the proxy is contacted, with a CONNECT to the warehouse. */
  probe = (ResolverProbe){0, 0, "", proxy_url};
  snprintf(probe.warehouse, sizeof(probe.warehouse), "%s/", host);
  rc = open_with_resolver(host, &probe);
  CHECK(rc != KernelStatusCode_Success, "proxy answer: open is attempted");
  pending(proxy, buf, sizeof(buf));
  CHECK(strncmp(buf, connect_line, strlen(connect_line)) == 0,
        "proxy answer sends CONNECT for the warehouse to the proxy");
  pending(warehouse, buf, sizeof(buf));
  CHECK(buf[0] == '\0', "proxy answer does not connect to the warehouse");
  CHECK(probe.releases == 1, "proxy answer: user_data released once");

  /* Another host is refused: no connection, no retry, the reason is reported. */
  probe = (ResolverProbe){0, 0, "", "direct"};
  snprintf(probe.warehouse, sizeof(probe.warehouse), "%s/", host);
  rc = open_with_resolver("https://other.example.invalid", &probe);
  KernelError err;
  memset(&err, 0, sizeof(err));
  CHECK(rc == KernelStatusCode_NetworkError && kernel_get_last_error(&err) &&
            err.message != NULL && !err.retryable &&
            strstr(err.message, "https://other.example.invalid:443: probe allows the warehouse "
                                "only") != NULL,
        "refused host fails without retry, naming the origin and reason");
  CHECK(probe.calls == 1, "a refusal is asked once and not retried");
  pending(warehouse, buf, sizeof(buf));
  CHECK(buf[0] == '\0', "refused host: nothing reaches the warehouse listener");
  pending(proxy, buf, sizeof(buf));
  CHECK(buf[0] == '\0', "refused host: nothing reaches the proxy listener");
  CHECK(probe.releases == 1, "refused open releases user_data once");
  close(warehouse);
  close(proxy);
}

/* Negotiate proxy setter; invalid combinations fail at open with
 * InvalidArgument before any network I/O. */
static void test_proxy_negotiate_setter(void) {
  KernelStatusCode rc = kernel_session_config_set_proxy_negotiate(NULL, NULL, NULL, NULL);
  CHECK(rc == KernelStatusCode_InvalidArgument, "set_proxy_negotiate(NULL config) → InvalidArgument");

  const char* proxy_user[] = {"u", NULL};
  const char* expected[] = {"Basic", "set_proxy"};
  for (int i = 0; i < 2; i++) {
    KernelSessionConfig* config = NULL;
    (void)kernel_session_config_new(&config);
    (void)kernel_session_config_set_warehouse(config, "https://192.0.2.1", "wh123");
    (void)kernel_session_config_set_auth_pat(config, "dapi-not-a-real-token");
    rc = kernel_session_config_set_proxy_negotiate(config, "HTTP", "proxy.corp", "CORP.EXAMPLE");
    CHECK(rc == KernelStatusCode_Success, "set_proxy_negotiate succeeds");
    if (proxy_user[i] != NULL) {
      (void)kernel_session_config_set_proxy(config, "http://192.0.2.1:3128", proxy_user[i], "p", NULL);
    }
    kernel_session_t* session = NULL;
    rc = kernel_session_open(config, &session);
    CHECK(rc == KernelStatusCode_InvalidArgument, "invalid Negotiate proxy open → InvalidArgument");
    KernelError err;
    memset(&err, 0, sizeof(err));
    CHECK(kernel_get_last_error(&err) && err.message != NULL &&
              strstr(err.message, expected[i]) != NULL,
          "invalid Negotiate proxy error names the cause");
  }
}
int main(void) {
  test_config_lifecycle();
  test_null_guards();
  test_open_requires_connection_and_auth();
  test_open_unreachable_host_errors();
  test_auth_external_setter();
  test_http_callback();
  test_proxy_resolver();
  test_http_path_and_m2m_setters();
  test_port_setter();
  test_setter_null_arg_rejected();
  test_proxy_and_tls_setters();
  test_tls_certificate_revocation_setter();
  test_proxy_negotiate_setter();
  test_socks_proxy_url();
  test_u2m_and_header_setters();
  test_identity_federation_client_id_setter();
  test_client_conf_setter();
  test_enable_geospatial_support_setter();
  test_init_logging();
  test_is_open_null_guards();
  test_submit_stub_rejects();
  test_bind_null_handle_rejected();
  test_executed_null_handle_rejected();

  if (failures == 0) {
    fprintf(stderr, "\nAll C ABI smoke checks passed.\n");
    return 0;
  }
  fprintf(stderr, "\n%d C ABI smoke check(s) FAILED.\n", failures);
  return 1;
}
