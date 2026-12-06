package io.github.rawwise.frontend.api.routes;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.rawwise.engine.txn.IsolationLevel;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.frontend.api.session.SessionManager;
import io.github.rawwise.frontend.api.session.TxnSession;
import io.github.rawwise.frontend.backend.BackendClient;
import io.javalin.Javalin;
import java.net.CookieManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class QueryRoutesTxnTest {

    private static final long TXN_ID = 123L;

    private final BackendClient backendClient = mock(BackendClient.class);
    private final SessionManager sessionManager = new SessionManager();
    private Javalin app;
    private HttpClient client;

    @BeforeEach
    void setUp() throws Exception {
        QueryRoutes routes = new QueryRoutes(null, backendClient, null, null, null, sessionManager);
        app = Javalin.create();
        app.post("/api/query", routes.submitQuery());
        app.post("/api/query/batch", routes.submitBatchQuery());
        app.post(
                "/test/txn",
                ctx -> {
                    long now = System.currentTimeMillis();
                    sessionManager.setTxnSession(
                            ctx,
                            new TxnSession(
                                    TXN_ID, IsolationLevel.READ_COMMITTED, Set.of(), now, now));
                });
        app.start(0);
        client = HttpClient.newBuilder().cookieHandler(new CookieManager()).build();
        assertEquals(200, post("/test/txn", "").statusCode());
    }

    @AfterEach
    void tearDown() {
        app.stop();
        client.close();
        sessionManager.close();
    }

    @Test
    void unsupportedCommitReturnsUnavailableAndKeepsTransaction() throws Exception {
        when(backendClient.commitTxn(TXN_ID))
                .thenThrow(new UnsupportedOperationException("commit unavailable"));

        var response = execute("COMMIT");
        assertAll(
                () -> assertEquals(503, response.statusCode(), response.body()),
                () -> assertTransactionStillActive());
    }

    @Test
    void unsupportedRollbackReturnsUnavailableAndKeepsTransaction() throws Exception {
        when(backendClient.abortTxn(TXN_ID))
                .thenThrow(new UnsupportedOperationException("abort unavailable"));

        var response = execute("ROLLBACK");
        assertAll(
                () -> assertEquals(503, response.statusCode(), response.body()),
                () -> assertTransactionStillActive());
    }

    @Test
    void unconfirmedRollbackReturnsUnavailableAndKeepsTransaction() throws Exception {
        when(backendClient.abortTxn(TXN_ID)).thenReturn(new TxnResult.AlreadyCommitted(456L));

        var response = execute("ROLLBACK");
        assertAll(
                () -> assertEquals(503, response.statusCode(), response.body()),
                () -> assertTransactionStillActive());
    }

    @Test
    void commitConflictReturnsConflictAndClearsTransaction() throws Exception {
        when(backendClient.commitTxn(TXN_ID)).thenReturn(new TxnResult.CommitConflict("conflict"));

        var response = execute("COMMIT");
        assertAll(
                () -> assertEquals(409, response.statusCode(), response.body()),
                () -> assertTrue(response.body().contains("TXN_CONFLICT"), response.body()),
                () -> assertTransactionCleared());
    }

    @Test
    void abortedCommitReturnsUnprocessableAndClearsTransaction() throws Exception {
        when(backendClient.commitTxn(TXN_ID))
                .thenReturn(new TxnResult.AbortResult(TXN_ID, "commit rejected"));

        var response = execute("COMMIT");
        assertAll(
                () -> assertEquals(422, response.statusCode(), response.body()),
                () -> assertTrue(response.body().contains("TXN_ABORTED"), response.body()),
                () -> assertTransactionCleared());
    }

    @Test
    void confirmedCommitClearsTransaction() throws Exception {
        when(backendClient.commitTxn(TXN_ID)).thenReturn(new TxnResult.CommitOk(456L));

        var response = execute("COMMIT");
        assertEquals(200, response.statusCode(), response.body());
        assertTrue(response.body().contains("456"), response.body());
        assertTransactionCleared();
    }

    @Test
    void replayedCommitClearsTransaction() throws Exception {
        when(backendClient.commitTxn(TXN_ID)).thenReturn(new TxnResult.AlreadyCommitted(456L));

        var response = execute("COMMIT");
        assertAll(
                () -> assertEquals(200, response.statusCode(), response.body()),
                () -> assertTrue(response.body().contains("456"), response.body()),
                () -> assertTransactionCleared());
    }

    @Test
    void confirmedRollbackClearsTransaction() throws Exception {
        when(backendClient.abortTxn(TXN_ID)).thenReturn(new TxnResult.AbortResult(TXN_ID, "abort"));

        var response = execute("ROLLBACK");
        assertEquals(200, response.statusCode(), response.body());
        assertTrue(response.body().contains("ABORTED"), response.body());
        assertTransactionCleared();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"COMMIT", "ROLLBACK"})
    void batchEndpointDoesNotFakeCompletionOfRemoteTransaction(String sql) throws Exception {
        when(backendClient.commitTxn(TXN_ID))
                .thenReturn(new TxnResult.OutcomeUnknown("unconfirmed"));
        when(backendClient.abortTxn(TXN_ID))
                .thenReturn(new TxnResult.OutcomeUnknown("unconfirmed"));

        var response = post("/api/query/batch", "{\"sqls\":[\"" + sql + "\"]}");
        assertAll(
                () -> assertEquals(503, response.statusCode(), response.body()),
                () -> assertTrue(response.body().contains("TXN_OUTCOME_UNKNOWN"), response.body()),
                () -> assertTransactionStillActive());
    }

    private void assertTransactionStillActive() throws Exception {
        var response = execute("BEGIN");
        assertEquals(409, response.statusCode(), response.body());
        assertTrue(response.body().contains("txnId=" + TXN_ID), response.body());
    }

    private void assertTransactionCleared() throws Exception {
        var response = execute("COMMIT");
        assertEquals(400, response.statusCode(), response.body());
        assertTrue(response.body().contains("NO_ACTIVE_TXN"), response.body());
    }

    private HttpResponse<String> execute(String sql) throws Exception {
        return post("/api/query", "{\"sql\":\"" + sql + "\"}");
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        return client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + app.port() + path))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
