package io.github.rawwise.backend.server.txn;

import io.github.rawwise.backend.server.auth.Principal;
import io.github.rawwise.engine.txn.IsolationLevel;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.txn.QueryTxnOutcomeResponse;
import java.util.Set;

public interface ServerTxnCoordinator {

    TxnHandle beginTxn(Set<String> tableIds, IsolationLevel level);

    TxnResult commitTxn(long txnId);

    TxnResult abortTxn(long txnId);

    boolean supportsTxnRecovery(Principal principal);

    TxnHandle beginRecoverableTxn(Set<String> tableIds, IsolationLevel level, Principal principal);

    TxnResult finishRecoverableTxn(
            long txnId, String recoveryId, Principal principal, boolean commit);

    QueryTxnOutcomeResponse queryTxnOutcome(String recoveryId, Principal principal);

    BatchHandle beginBatch(String tableId, String batchId, int expectedShardCount);

    TxnResult commitBatch(String batchId);

    TxnResult abortBatch(String batchId);

    RecoveryDecision decideBatchRecovery(String idempotencyKey);
}
