package io.github.rawwise.backend.server.txn;

import io.github.rawwise.backend.server.auth.AuthServerInterceptor;
import io.github.rawwise.engine.txn.IsolationLevel;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.txn.AbortTxnRequest;
import io.github.rawwise.txn.AbortTxnResponse;
import io.github.rawwise.txn.BeginTxnRequest;
import io.github.rawwise.txn.BeginTxnResponse;
import io.github.rawwise.txn.CommitTxnRequest;
import io.github.rawwise.txn.CommitTxnResponse;
import io.github.rawwise.txn.QueryTxnOutcomeRequest;
import io.github.rawwise.txn.QueryTxnOutcomeResponse;
import io.github.rawwise.txn.TxnCoordinatorServiceGrpc;
import io.github.rawwise.txn.TxnOutcome;
import io.grpc.stub.StreamObserver;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class ServerTxnCoordinatorGrpcService
        extends TxnCoordinatorServiceGrpc.TxnCoordinatorServiceImplBase {

    private final ServerTxnCoordinator coordinator;

    public ServerTxnCoordinatorGrpcService(ServerTxnCoordinator coordinator) {
        this.coordinator = coordinator;
    }

    @Override
    public void beginTxn(
            BeginTxnRequest request, StreamObserver<BeginTxnResponse> responseObserver) {
        Set<String> tableIds = Set.copyOf(request.getTableIdsList());
        IsolationLevel level = IsolationLevel.fromString(request.getIsolationLevel());

        log.info("ServerTxnCoordinator.beginTxn: tables={} level={}", tableIds, level);

        try {
            TxnHandle handle =
                    request.getEnableRecovery()
                            ? coordinator.beginRecoverableTxn(
                                    tableIds, level, AuthServerInterceptor.PRINCIPAL_KEY.get())
                            : coordinator.beginTxn(tableIds, level);

            BeginTxnResponse response =
                    BeginTxnResponse.newBuilder()
                            .setTxnId(handle.txnId())
                            .setRecoveryId(handle.recoveryId())
                            .putAllNodeAssignments(handle.nodeAssignments())
                            .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("beginTxn failed: {}", e.getMessage(), e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("beginTxn failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }

    @Override
    public void commitTxn(
            CommitTxnRequest request, StreamObserver<CommitTxnResponse> responseObserver) {
        long txnId = request.getTxnId();
        log.info("ServerTxnCoordinator.commitTxn: txnId={}", txnId);

        try {
            TxnResult result =
                    request.getRecoveryId().isEmpty()
                            ? coordinator.commitTxn(txnId)
                            : coordinator.finishRecoverableTxn(
                                    txnId,
                                    request.getRecoveryId(),
                                    AuthServerInterceptor.PRINCIPAL_KEY.get(),
                                    true);

            CommitTxnResponse.Builder builder = CommitTxnResponse.newBuilder();
            switch (result) {
                case TxnResult.CommitOk ok ->
                        builder.setSuccess(true)
                                .setCommitTs(ok.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                case TxnResult.AlreadyCommitted committed ->
                        builder.setSuccess(true)
                                .setCommitTs(committed.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                case TxnResult.CommitConflict conflict ->
                        builder.setConflictReason(conflict.reason())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_OCC_CONFLICT);
                case TxnResult.AbortResult abort ->
                        builder.setConflictReason(abort.reason())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_ABORTED);
                case TxnResult.OutcomeUnknown unknown ->
                        builder.setConflictReason(unknown.reason())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_UNKNOWN);
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("commitTxn failed: {}", e.getMessage(), e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("commitTxn failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }

    @Override
    public void getTxnRecoveryCapability(
            io.github.rawwise.txn.TxnRecoveryCapabilityRequest request,
            StreamObserver<io.github.rawwise.txn.TxnRecoveryCapabilityResponse> observer) {
        observer.onNext(
                io.github.rawwise.txn.TxnRecoveryCapabilityResponse.newBuilder()
                        .setSupported(
                                coordinator.supportsTxnRecovery(
                                        AuthServerInterceptor.PRINCIPAL_KEY.get()))
                        .build());
        observer.onCompleted();
    }

    @Override
    public void queryTxnOutcome(
            QueryTxnOutcomeRequest request, StreamObserver<QueryTxnOutcomeResponse> observer) {
        observer.onNext(
                coordinator.queryTxnOutcome(
                        request.getRecoveryId(), AuthServerInterceptor.PRINCIPAL_KEY.get()));
        observer.onCompleted();
    }

    @Override
    public void abortTxn(
            AbortTxnRequest request, StreamObserver<AbortTxnResponse> responseObserver) {
        long txnId = request.getTxnId();
        log.info("ServerTxnCoordinator.abortTxn: txnId={}", txnId);

        try {
            TxnResult result =
                    request.getRecoveryId().isEmpty()
                            ? coordinator.abortTxn(txnId)
                            : coordinator.finishRecoverableTxn(
                                    txnId,
                                    request.getRecoveryId(),
                                    AuthServerInterceptor.PRINCIPAL_KEY.get(),
                                    false);

            AbortTxnResponse.Builder builder =
                    AbortTxnResponse.newBuilder().setReason(result.message());
            switch (result) {
                case TxnResult.AbortResult aborted ->
                        builder.setSuccess(true).setOutcome(TxnOutcome.TXN_OUTCOME_ABORTED);
                case TxnResult.CommitOk ok ->
                        builder.setCommitTs(ok.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                case TxnResult.AlreadyCommitted committed ->
                        builder.setCommitTs(committed.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                case TxnResult.CommitConflict conflict ->
                        builder.setOutcome(TxnOutcome.TXN_OUTCOME_OCC_CONFLICT);
                default -> builder.setOutcome(TxnOutcome.TXN_OUTCOME_UNKNOWN);
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("abortTxn failed: {}", e.getMessage(), e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("abortTxn failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }
}
