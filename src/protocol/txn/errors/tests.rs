use super::*;

#[test]
fn txn_error_matrix_matches_pinned_java_handlers() {
    use crate::error::{
        CLUSTER_AUTHORIZATION_FAILED, CONCURRENT_TRANSACTIONS, COORDINATOR_NOT_AVAILABLE,
        FENCED_INSTANCE_ID, GROUP_AUTHORIZATION_FAILED, ILLEGAL_GENERATION, INVALID_PRODUCER_EPOCH,
        INVALID_PRODUCER_ID_MAPPING, INVALID_TXN_STATE, MESSAGE_TOO_LARGE, NOT_COORDINATOR,
        OPERATION_NOT_ATTEMPTED, OUT_OF_ORDER_SEQUENCE_NUMBER, PRODUCER_FENCED, REQUEST_TIMED_OUT,
        TOPIC_AUTHORIZATION_FAILED, TRANSACTIONAL_ID_AUTHORIZATION_FAILED, TRANSACTION_ABORTABLE,
        UNKNOWN_MEMBER_ID, UNKNOWN_PRODUCER_ID, UNSUPPORTED_FOR_MESSAGE_FORMAT,
        UNSUPPORTED_VERSION,
    };
    use TxnErrorDisposition::{Abortable, Fatal, Retriable};

    // Produce batch failures (maybeTransitionToErrorState): the fatal five,
    // everything else abortable.
    for code in [
        CLUSTER_AUTHORIZATION_FAILED,
        TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        PRODUCER_FENCED,
        UNSUPPORTED_VERSION,
        INVALID_PRODUCER_ID_MAPPING,
    ] {
        assert_eq!(classify_produce_error(code), Fatal, "produce {code}");
    }
    for code in [
        UNKNOWN_PRODUCER_ID,
        INVALID_PRODUCER_EPOCH,
        INVALID_TXN_STATE,
        OUT_OF_ORDER_SEQUENCE_NUMBER,
        MESSAGE_TOO_LARGE,
        TOPIC_AUTHORIZATION_FAILED,
    ] {
        assert_eq!(classify_produce_error(code), Abortable, "produce {code}");
    }

    // EndTxn: retriable retried; fencing/identity fatal; unknown-pid
    // abortable-if-possible; abortable-while-aborting fatal.
    assert_eq!(
        classify_end_txn_error(REQUEST_TIMED_OUT, false, true),
        Retriable
    );
    assert_eq!(
        classify_end_txn_error(NOT_COORDINATOR, true, true),
        Retriable
    );
    for code in [
        INVALID_PRODUCER_EPOCH,
        PRODUCER_FENCED,
        TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        INVALID_TXN_STATE,
        INVALID_PRODUCER_ID_MAPPING,
    ] {
        assert_eq!(
            classify_end_txn_error(code, false, true),
            Fatal,
            "endtxn {code}"
        );
        assert_eq!(
            classify_end_txn_error(code, true, true),
            Fatal,
            "endtxn abort {code}"
        );
    }
    assert_eq!(
        classify_end_txn_error(UNKNOWN_PRODUCER_ID, false, true),
        Abortable
    );
    assert_eq!(
        classify_end_txn_error(UNKNOWN_PRODUCER_ID, false, false),
        Fatal
    );
    assert_eq!(
        classify_end_txn_error(TRANSACTION_ABORTABLE, false, true),
        Abortable
    );
    assert_eq!(
        classify_end_txn_error(TRANSACTION_ABORTABLE, true, true),
        Fatal
    );
    assert_eq!(
        classify_end_txn_error(MESSAGE_TOO_LARGE, false, true),
        Fatal
    );

    // AddPartitionsToTxn: concurrent retried; fencing/identity fatal;
    // authorization and partition errors abortable.
    assert_eq!(
        classify_add_partitions_error(CONCURRENT_TRANSACTIONS, true),
        Retriable
    );
    assert_eq!(
        classify_add_partitions_error(COORDINATOR_NOT_AVAILABLE, true),
        Retriable
    );
    for code in [
        INVALID_PRODUCER_EPOCH,
        PRODUCER_FENCED,
        TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        INVALID_TXN_STATE,
        INVALID_PRODUCER_ID_MAPPING,
    ] {
        assert_eq!(
            classify_add_partitions_error(code, true),
            Fatal,
            "add-partitions {code}"
        );
    }
    for code in [
        TOPIC_AUTHORIZATION_FAILED,
        OPERATION_NOT_ATTEMPTED,
        TRANSACTION_ABORTABLE,
        MESSAGE_TOO_LARGE,
    ] {
        assert_eq!(
            classify_add_partitions_error(code, true),
            Abortable,
            "add-partitions {code}"
        );
    }
    assert_eq!(
        classify_add_partitions_error(UNKNOWN_PRODUCER_ID, true),
        Abortable
    );
    assert_eq!(
        classify_add_partitions_error(UNKNOWN_PRODUCER_ID, false),
        Fatal
    );

    // AddOffsetsToTxn: group auth abortable; fencing/identity and unlisted
    // codes fatal.
    assert_eq!(
        classify_add_offsets_error(REQUEST_TIMED_OUT, true),
        Retriable
    );
    for code in [
        INVALID_PRODUCER_EPOCH,
        PRODUCER_FENCED,
        TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        INVALID_TXN_STATE,
        INVALID_PRODUCER_ID_MAPPING,
        MESSAGE_TOO_LARGE,
    ] {
        assert_eq!(
            classify_add_offsets_error(code, true),
            Fatal,
            "add-offsets {code}"
        );
    }
    for code in [GROUP_AUTHORIZATION_FAILED, TRANSACTION_ABORTABLE] {
        assert_eq!(
            classify_add_offsets_error(code, true),
            Abortable,
            "add-offsets {code}"
        );
    }
    assert_eq!(
        classify_add_offsets_error(UNKNOWN_PRODUCER_ID, true),
        Abortable
    );
    assert_eq!(
        classify_add_offsets_error(UNKNOWN_PRODUCER_ID, false),
        Fatal
    );

    // TxnOffsetCommit: group/offset errors abortable; fencing fatal.
    assert_eq!(classify_txn_offset_commit_error(NOT_COORDINATOR), Retriable);
    for code in [
        GROUP_AUTHORIZATION_FAILED,
        FENCED_INSTANCE_ID,
        TRANSACTION_ABORTABLE,
        UNKNOWN_MEMBER_ID,
        ILLEGAL_GENERATION,
    ] {
        assert_eq!(
            classify_txn_offset_commit_error(code),
            Abortable,
            "txn-offset-commit {code}"
        );
    }
    for code in [
        INVALID_PRODUCER_EPOCH,
        PRODUCER_FENCED,
        TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        UNSUPPORTED_FOR_MESSAGE_FORMAT,
        MESSAGE_TOO_LARGE,
    ] {
        assert_eq!(
            classify_txn_offset_commit_error(code),
            Fatal,
            "txn-offset-commit {code}"
        );
    }

    // InitProducerId: auth abortable here (fatal on the Produce path).
    assert_eq!(
        classify_init_producer_id_error(COORDINATOR_NOT_AVAILABLE),
        Retriable
    );
    for code in [
        TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
        CLUSTER_AUTHORIZATION_FAILED,
        TRANSACTION_ABORTABLE,
    ] {
        assert_eq!(
            classify_init_producer_id_error(code),
            Abortable,
            "init-pid {code}"
        );
    }
    for code in [INVALID_PRODUCER_EPOCH, PRODUCER_FENCED, MESSAGE_TOO_LARGE] {
        assert_eq!(
            classify_init_producer_id_error(code),
            Fatal,
            "init-pid {code}"
        );
    }

    // Epoch-bump capability (KIP-360 vs transaction V2).
    assert!(client_epoch_bump_capable(3, 4));
    assert!(client_epoch_bump_capable(4, 0));
    assert!(!client_epoch_bump_capable(3, 5));
    assert!(!client_epoch_bump_capable(2, 4));
    assert!(can_handle_abortable_error(3, 4));
    assert!(can_handle_abortable_error(3, 5));
    assert!(can_handle_abortable_error(0, 5));
    assert!(!can_handle_abortable_error(2, 4));
}
