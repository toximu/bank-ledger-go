package bank

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestUserInitialBalanceAndSnapshot(t *testing.T) {
	l := NewLedger()
	alice := l.GetOrCreateUser("Alice")

	if alice.Name() != "Alice" {
		t.Fatalf("expected name Alice, got %q", alice.Name())
	}
	if alice.Balance() != InitialBalance {
		t.Fatalf("expected balance %d, got %d", InitialBalance, alice.Balance())
	}
	if got := l.GetOrCreateUser("Alice"); got != alice {
		t.Fatal("expected GetOrCreateUser to return the same *User pointer")
	}

	txs, bal := alice.SnapshotTransactions(10)
	if bal != InitialBalance {
		t.Fatalf("expected snapshot balance %d, got %d", InitialBalance, bal)
	}
	if len(txs) != 1 {
		t.Fatalf("expected 1 initial transaction, got %d", len(txs))
	}
	if txs[0].Counterparty != nil || txs[0].CounterpartyName() != "-" {
		t.Fatalf("expected nil counterparty with name '-', got %+v", txs[0])
	}
	if txs[0].BalanceDelta != InitialBalance {
		t.Fatalf("expected delta %d, got %d", InitialBalance, txs[0].BalanceDelta)
	}

	if empty, _ := alice.SnapshotTransactions(0); len(empty) != 0 {
		t.Fatalf("expected empty snapshot for n=0, got %d", len(empty))
	}
	if neg, _ := alice.SnapshotTransactions(-5); len(neg) != 0 {
		t.Fatalf("expected empty snapshot for n=-5, got %d", len(neg))
	}
}

func TestTransfer(t *testing.T) {
	l := NewLedger()
	alice := l.GetOrCreateUser("Alice")
	bob := l.GetOrCreateUser("Bob")

	t.Run("success", func(t *testing.T) {
		if err := alice.Transfer(bob, 40, "Coffee"); err != nil {
			t.Fatalf("unexpected transfer error: %v", err)
		}
		if alice.Balance() != 60 {
			t.Fatalf("expected Alice balance 60, got %d", alice.Balance())
		}
		if bob.Balance() != 140 {
			t.Fatalf("expected Bob balance 140, got %d", bob.Balance())
		}
	})

	t.Run("not enough funds", func(t *testing.T) {
		err := alice.Transfer(bob, 100, "Too expensive")
		if !errors.Is(err, ErrNotEnoughFunds) {
			t.Fatalf("expected ErrNotEnoughFunds, got %v", err)
		}

		var nef *NotEnoughFundsError
		if !errors.As(err, &nef) {
			t.Fatalf("expected *NotEnoughFundsError, got %T", err)
		}
		if nef.CurrentBalance != 60 || nef.Requested != 100 {
			t.Fatalf("unexpected error fields: %+v", nef)
		}
		if alice.Balance() != 60 || bob.Balance() != 140 {
			t.Fatal("balances must not change after failed transfer")
		}
	})

	t.Run("invalid amount", func(t *testing.T) {
		for _, amt := range []int{0, -10} {
			if err := alice.Transfer(bob, amt, "bad"); !errors.Is(err, ErrInvalidAmount) {
				t.Fatalf("amount %d: expected ErrInvalidAmount, got %v", amt, err)
			}
		}
	})

	t.Run("self transfer", func(t *testing.T) {
		if err := alice.Transfer(alice, 10, "self"); !errors.Is(err, ErrSelfTransfer) {
			t.Fatalf("expected ErrSelfTransfer, got %v", err)
		}
	})
}

func TestConcurrentTransfersNoDeadlock(t *testing.T) {
	l := NewLedger()
	alice := l.GetOrCreateUser("Alice")
	bob := l.GetOrCreateUser("Bob")

	const workers = 20
	const iterations = 100

	var wg sync.WaitGroup
	wg.Add(workers)

	for i := range workers {
		go func(id int) {
			defer wg.Done()
			for range iterations {
				if id%2 == 0 {
					_ = alice.Transfer(bob, 1, "a->b")
				} else {
					_ = bob.Transfer(alice, 1, "b->a")
				}
			}
		}(i)
	}

	wg.Wait()

	total := alice.Balance() + bob.Balance()
	if total != 2*InitialBalance {
		t.Fatalf("money conservation violated: total=%d, want=%d", total, 2*InitialBalance)
	}
}

func TestMonitorAndUnsubscribe(t *testing.T) {
	l := NewLedger()
	alice := l.GetOrCreateUser("Alice")
	bob := l.GetOrCreateUser("Bob")

	snapshot, bal, updates, unsubscribe := alice.Monitor(5)
	defer unsubscribe()

	if len(snapshot) != 1 || bal != InitialBalance {
		t.Fatalf("unexpected snapshot: len=%d, bal=%d", len(snapshot), bal)
	}

	if err := bob.Transfer(alice, 25, "Gift"); err != nil {
		t.Fatalf("transfer failed: %v", err)
	}

	select {
	case tx, ok := <-updates:
		if !ok {
			t.Fatal("updates channel closed unexpectedly")
		}
		if tx.CounterpartyName() != "Bob" || tx.BalanceDelta != 25 || tx.Comment != "Gift" {
			t.Fatalf("unexpected transaction in monitor: %+v", tx)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for transaction update")
	}

	unsubscribe()

	select {
	case _, ok := <-updates:
		if ok {
			t.Fatal("expected updates channel to be closed after unsubscribe")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for channel close")
	}

	if err := bob.Transfer(alice, 10, "After unsubscribe"); err != nil {
		t.Fatalf("transfer after unsubscribe failed: %v", err)
	}
}
