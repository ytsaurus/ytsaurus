package internal

type Verb string

const (
	VerbCreate             Verb = "create"
	VerbExists             Verb = "exists"
	VerbRemove             Verb = "remove"
	VerbGet                Verb = "get"
	VerbSet                Verb = "set"
	VerbMultisetAttributes Verb = "multiset_attributes"
	VerbList               Verb = "list"
	VerbCopy               Verb = "copy"
	VerbMove               Verb = "move"
	VerbLink               Verb = "link"
	VerbConcatenate        Verb = "concatenate"

	VerbWriteFile        Verb = "write_file"
	VerbReadFile         Verb = "read_file"
	VerbPutFileToCache   Verb = "put_file_to_cache"
	VerbGetFileFromCache Verb = "get_file_from_cache"

	VerbWriteTable Verb = "write_table"
	VerbReadTable  Verb = "read_table"

	VerbStartDistributedWriteSession  Verb = "start_distributed_write_session"
	VerbPingDistributedWriteSession   Verb = "ping_distributed_write_session"
	VerbFinishDistributedWriteSession Verb = "finish_distributed_write_session"
	VerbWriteTableFragment            Verb = "write_table_fragment"

	VerbStartDistributedWriteFileSession  Verb = "start_distributed_write_file_session"
	VerbPingDistributedWriteFileSession   Verb = "ping_distributed_write_file_session"
	VerbFinishDistributedWriteFileSession Verb = "finish_distributed_write_file_session"
	VerbWriteFileFragment                 Verb = "write_file_fragment"

	VerbListOperations      Verb = "list_operations"
	VerbStartOperation      Verb = "start_operation"
	VerbGetOperation        Verb = "get_operation"
	VerbListJobs            Verb = "list_jobs"
	VerbGetJobStderr        Verb = "get_job_stderr"
	VerbListOperationEvents Verb = "list_operation_events"

	VerbStartTransaction  Verb = "start_transaction"
	VerbPingTransaction   Verb = "ping_transaction"
	VerbAbortTransaction  Verb = "abort_transaction"
	VerbCommitTransaction Verb = "commit_transaction"

	VerbAddMember    Verb = "add_member"
	VerbRemoveMember Verb = "remove_member"

	VerbBuildMasterSnapshots Verb = "build_master_snapshots"
	VerbBuildSnapshot        Verb = "build_snapshot"

	VerbDisableChunkLocations   Verb = "disable_chunk_locations"
	VerbDestroyChunkLocations   Verb = "destroy_chunk_locations"
	VerbResurrectChunkLocations Verb = "resurrect_chunk_locations"

	VerbRequestRestart Verb = "request_restart"

	VerbTransferAccountResources Verb = "transfer_account_resources"
	VerbTransferPoolResources    Verb = "transfer_pool_resources"

	VerbLock   Verb = "lock"
	VerbUnlock Verb = "unlock"

	VerbInsertRows Verb = "insert_rows"
	VerbLookupRows Verb = "lookup_rows"
	VerbDeleteRows Verb = "delete_rows"
	VerbSelectRows Verb = "select_rows"
	VerbLockRows   Verb = "lock_rows"

	VerbPushQueueProducer Verb = "push_queue_producer"

	VerbPullQueueConsumer Verb = "pull_queue_consumer"

	VerbMountTable   Verb = "mount_table"
	VerbUnmountTable Verb = "unmount_table"
	VerbRemountTable Verb = "remount_table"
	VerbReshardTable Verb = "reshard_table"

	VerbGenerateTimestamp Verb = "generate_timestamp"

	VerbLocateSkynetShare Verb = "locate_skynet_share"

	VerbGetInSyncReplicas Verb = "get_in_sync_replicas"

	VerbStartQuery      Verb = "start_query"
	VerbAbortQuery      Verb = "abort_query"
	VerbGetQuery        Verb = "get_query"
	VerbListQueries     Verb = "list_queries"
	VerbGetQueryResult  Verb = "get_query_result"
	VerbReadQueryResult Verb = "read_query_result"
	VerbAlterQuery      Verb = "alter_query"

	VerbPartitionTables    Verb = "partition_tables"
	VerbReadTablePartition Verb = "read_table_partition"

	VerbGetTableColumnarStatistics Verb = "get_table_columnar_statistics"
)

func (v Verb) hasInput() bool {
	switch v {
	case VerbSet, VerbMultisetAttributes, VerbWriteFile, VerbWriteTable, VerbWriteTableFragment, VerbWriteFileFragment:
		return true

	case VerbInsertRows, VerbDeleteRows, VerbLookupRows, VerbLockRows, VerbPushQueueProducer:
		return true

	case VerbGetInSyncReplicas:
		return true
	}

	return false
}

func (v Verb) IsHeavy() bool {
	switch v {
	case VerbReadFile, VerbWriteFile, VerbReadTable, VerbWriteTable, VerbWriteTableFragment, VerbWriteFileFragment:
		return true

	case VerbLocateSkynetShare:
		return true

	case VerbLookupRows, VerbDeleteRows, VerbSelectRows, VerbInsertRows, VerbLockRows, VerbPushQueueProducer:
		return true

	case VerbGetJobStderr:
		return true

	case VerbGetInSyncReplicas:
		return true

	case VerbReadQueryResult:
		return true

	case VerbPullQueueConsumer:
		return true

	case VerbPartitionTables, VerbReadTablePartition, VerbGetTableColumnarStatistics:
		return true

	case VerbConcatenate:
		return true
	}

	return false
}

func (v Verb) volatile() bool {
	switch v {
	case VerbGet, VerbList, VerbExists, VerbReadFile, VerbReadTable, VerbGetOperation, VerbGetFileFromCache, VerbListJobs, VerbGetJobStderr, VerbListOperationEvents, VerbListOperations:
		return false

	case VerbLocateSkynetShare:
		return false

	case VerbSelectRows, VerbLookupRows:
		return false

	case VerbGenerateTimestamp:
		return false

	case VerbGetInSyncReplicas:
		return false

	case VerbStartQuery, VerbAbortQuery, VerbGetQuery, VerbListQueries, VerbGetQueryResult, VerbReadQueryResult, VerbAlterQuery:
		return false

	case VerbPullQueueConsumer:
		return false

	case VerbPartitionTables, VerbReadTablePartition, VerbGetTableColumnarStatistics:
		return false
	}

	return true
}

func (v Verb) String() string {
	return string(v)
}

func (v Verb) HTTPMethod() string {
	if v.hasInput() {
		return "PUT"
	} else if v.volatile() {
		return "POST"
	} else {
		return "GET"
	}
}
