package txn

import (
	"context"
	"minidb/pkg/types"
	"sync"
	"sync/atomic"
)

type TxnState int

const (
	TxnActive TxnState = iota
	TxnCommitted
	TxnAborted
)

type Transaction struct {
	ID    types.TxnID
	State TxnState
	// hasWrites is set by the engine after a successful WAL append.
	// Read-only txns skip the commit-time fsync to avoid paying ~1ms
	// per read. Protected by TxnManager.mu.
	hasWrites bool
}

// TxnManager tracks live transactions and their commit/abort state.
//
// Memory policy:
//   - Committed txns are evicted from activeTxns. GetTxnState falls back
//     to "id < nextTxID => Committed" so visibility checks still return
//     the right answer without retaining the record.
//   - Aborted txns must stay reachable forever (the fallback would
//     mis-classify them as Committed), so we keep them in a compact
//     abortedTxns set. A real system would GC this set once no visible
//     tuple still references the txn; we don't yet.
type TxnManager struct {
	mu          sync.RWMutex
	nextTxID    uint64
	activeTxns  map[types.TxnID]*Transaction
	abortedTxns map[types.TxnID]struct{}

	// commitSyncer, if set, runs before a Commit is marked durable. It
	// exists so the storage engine can fsync the WAL before any reader
	// is allowed to observe the committed txn.
	commitSyncer func(context.Context) error
}

func NewTxnManager() *TxnManager {
	return &TxnManager{
		nextTxID:    1,
		activeTxns:  make(map[types.TxnID]*Transaction),
		abortedTxns: make(map[types.TxnID]struct{}),
	}
}

// SetCommitSyncer installs a hook that runs inside Commit before the
// transaction is marked committed. The typical implementation calls
// wal.Flush so durability precedes visibility.
func (tm *TxnManager) SetCommitSyncer(fn func(context.Context) error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.commitSyncer = fn
}

func (tm *TxnManager) Begin(ctx context.Context) *Transaction {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	id := types.TxnID(atomic.AddUint64(&tm.nextTxID, 1))
	txn := &Transaction{
		ID:    id,
		State: TxnActive,
	}
	tm.activeTxns[id] = txn
	return txn
}

// MarkDirty records that the given transaction performed a write. Called
// by the storage engine after a successful WAL append so Commit knows
// it must fsync.
func (tm *TxnManager) MarkDirty(id types.TxnID) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if t, ok := tm.activeTxns[id]; ok {
		t.hasWrites = true
	}
}

func (tm *TxnManager) Commit(ctx context.Context, txn *Transaction) error {
	// Snapshot the state we need under the lock.
	tm.mu.RLock()
	syncer := tm.commitSyncer
	hasWrites := false
	if t, ok := tm.activeTxns[txn.ID]; ok {
		hasWrites = t.hasWrites
	}
	tm.mu.RUnlock()

	// Durability: fsync the WAL before the txn is visible as committed.
	// Read-only txns skip this to avoid a ~1ms stall per read.
	if hasWrites && syncer != nil {
		if err := syncer(ctx); err != nil {
			return err
		}
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()

	delete(tm.activeTxns, txn.ID)
	txn.State = TxnCommitted
	return nil
}

func (tm *TxnManager) Abort(ctx context.Context, txn *Transaction) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	delete(tm.activeTxns, txn.ID)
	tm.abortedTxns[txn.ID] = struct{}{}
	txn.State = TxnAborted
	return nil
}

func (tm *TxnManager) GetTxnState(id types.TxnID) TxnState {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	if txn, ok := tm.activeTxns[id]; ok {
		return txn.State
	}
	if _, ok := tm.abortedTxns[id]; ok {
		return TxnAborted
	}

	// Evicted from activeTxns and not in the aborted set → committed
	// (or it's a txn ID we never issued, which can't be asked about by
	// well-formed code). Begin increments nextTxID then returns it, so
	// every issued ID satisfies id <= nextTxID.
	if uint64(id) <= atomic.LoadUint64(&tm.nextTxID) {
		return TxnCommitted
	}
	return TxnAborted
}

// IsVisible checks if a tuple version is visible to the given transaction.
func (tm *TxnManager) IsVisible(txnID types.TxnID, tuple *types.Tuple) bool {
	// 1. Check Creator (Xmin)
	if tuple.Xmin == txnID {
		// Created by us. Check if deleted by us.
		if tuple.Xmax == txnID {
			return false // Created and deleted by us
		}
		return true // Created by us, not deleted
	}

	// Created by someone else. Must be COMMITTED.
	if tm.GetTxnState(tuple.Xmin) != TxnCommitted {
		return false
	}

	// Created by committed. Check if deleted.
	if tuple.Xmax != 0 {
		if tuple.Xmax == txnID {
			return false // Deleted by us
		}
		// Deleted by someone else. If committed, then it's effectively deleted.
		if tm.GetTxnState(tuple.Xmax) == TxnCommitted {
			return false
		}
	}

	return true
}
