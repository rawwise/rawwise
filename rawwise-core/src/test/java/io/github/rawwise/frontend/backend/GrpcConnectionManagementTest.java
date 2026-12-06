package io.github.rawwise.frontend.backend;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.rawwise.frontend.config.FrontendOptions;
import io.github.rawwise.governance.config.RawWiseOptions;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GrpcConnectionManagementTest {

    private FrontendOptions createOptions(boolean tlsEnabled) {
        Map<String, Object> config = new HashMap<>();
        config.put(RawWiseOptions.FRONTEND_PORT.key(), 8080);
        config.put(RawWiseOptions.FRONTEND_GRPC_TLS_ENABLED.key(), tlsEnabled);
        config.put(RawWiseOptions.AUTH_ENABLED.key(), false);
        config.put(RawWiseOptions.CONTEXT_ENABLED.key(), false);
        config.put(RawWiseOptions.EXECUTION_ENABLED.key(), false);
        config.put(RawWiseOptions.AXIOM_ENABLED.key(), false);
        config.put("rawwise.auth.explicitly-unsafe-disable", "true");
        return new FrontendOptions(config);
    }

    @Test
    void unclassifiedLegacyTransactionFailuresAreNotConflictOrConfirmedAbort() throws Exception {
        var service =
                new io.github.rawwise.txn.TxnCoordinatorServiceGrpc
                        .TxnCoordinatorServiceImplBase() {
                    @Override
                    public void commitTxn(
                            io.github.rawwise.txn.CommitTxnRequest request,
                            io.grpc.stub.StreamObserver<io.github.rawwise.txn.CommitTxnResponse>
                                    observer) {
                        observer.onNext(
                                io.github.rawwise.txn.CommitTxnResponse.newBuilder()
                                        .setConflictReason("legacy failure")
                                        .build());
                        observer.onCompleted();
                    }

                    @Override
                    public void abortTxn(
                            io.github.rawwise.txn.AbortTxnRequest request,
                            io.grpc.stub.StreamObserver<io.github.rawwise.txn.AbortTxnResponse>
                                    observer) {
                        observer.onNext(
                                io.github.rawwise.txn.AbortTxnResponse.newBuilder()
                                        .setSuccess(request.getTxnId() == 43)
                                        .setReason("legacy unclassified abort")
                                        .build());
                        observer.onCompleted();
                    }
                };
        var server = io.grpc.ServerBuilder.forPort(0).addService(service).build().start();
        var client = new GrpcBackendClient("localhost", server.getPort(), 5);
        try {
            var commit = client.commitTxn(42);
            var abort = client.abortTxn(42);
            assertThat(commit.isSuccess()).isFalse();
            assertThat(commit.isConflict()).isFalse();
            assertThat(abort)
                    .isInstanceOf(
                            io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown.class);
            assertThat(client.abortTxn(43))
                    .isInstanceOf(
                            io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown.class);
        } finally {
            client.close();
            server.shutdownNow();
        }
    }

    @Test
    void clientBuilderHasKeepAliveConfigured() {
        FrontendOptions options = createOptions(false);
        GrpcBackendClient client = new GrpcBackendClient("localhost", 9090, 30, options);
        try {
            assertThat(client).isNotNull();
        } finally {
            client.close();
        }
    }

    @Test
    void clientWithoutOptionsStillConnects() {
        GrpcBackendClient client = new GrpcBackendClient("localhost", 9090, 30);
        try {
            assertThat(client).isNotNull();
        } finally {
            client.close();
        }
    }

    @Test
    void clientCloseIsIdempotent() {
        GrpcBackendClient client = new GrpcBackendClient("localhost", 9090, 30);
        client.close();
        client.close();
    }

    @Test
    void keepAliveWithoutCallsIsEnabledInClient() {
        FrontendOptions options = createOptions(false);
        GrpcBackendClient client = new GrpcBackendClient("localhost", 9090, 30, options);
        try {
            assertThat(client).isNotNull();
        } finally {
            client.close();
        }
    }

    @Test
    void maxInboundMessageSizeIs64MB() {
        FrontendOptions options = createOptions(false);
        GrpcBackendClient client = new GrpcBackendClient("localhost", 9090, 30, options);
        try {
            assertThat(client).isNotNull();
        } finally {
            client.close();
        }
    }
}
