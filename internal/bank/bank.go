package bank

import (
	"errors"
	"fmt"
	"sync"
)

const (
	InitialBalance    = 100
	monitorBufferSize = 64
)

var (
	ErrNotEnoughFunds = errors.New("not enough funds")
	ErrInvalidAmount  = errors.New("transfer amount must be positive")
	ErrSelfTransfer   = errors.New("cannot transfer to yourself")
)

type NotEnoughFundsError struct {
	CurrentBalance int
	Requested      int
}

func (e *NotEnoughFundsError) Error() string {
	return fmt.Sprintf(
		"Not enough funds: %d XTS available, %d XTS requested",
		e.CurrentBalance, e.Requested,
	)
}

func (e *NotEnoughFundsError) Unwrap() error {
	return ErrNotEnoughFunds
}

type Transaction struct {
	Counterparty *User
	BalanceDelta int
	Comment      string
}

func (t Transaction) CounterpartyName() string {
	if t.Counterparty == nil {
		return "-"
	}
	return t.Counterparty.Name()
}

type User struct {
	username string

	mu           sync.RWMutex
	balance      int
	transactions []Transaction
	subscribers  map[uint64]chan Transaction
	nextSubID    uint64
}

func newUser(username string) *User {
	initialTx := Transaction{
		Counterparty: nil,
		BalanceDelta: InitialBalance,
		Comment:      "Initial deposit for " + username,
	}
	return &User{
		username:     username,
		balance:      InitialBalance,
		transactions: []Transaction{initialTx},
		subscribers:  make(map[uint64]chan Transaction),
	}
}

func (u *User) Name() string {
	return u.username
}

func (u *User) Balance() int {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.balance
}

func (u *User) Transfer(counterparty *User, amount int, comment string) error {
	if counterparty == nil {
		return errors.New("counterparty cannot be nil")
	}
	if u == counterparty {
		return ErrSelfTransfer
	}
	if amount <= 0 {
		return ErrInvalidAmount
	}

	first, second := u, counterparty
	if u.username > counterparty.username {
		first, second = counterparty, u
	}

	first.mu.Lock()
	defer first.mu.Unlock()
	second.mu.Lock()
	defer second.mu.Unlock()

	if u.balance < amount {
		return &NotEnoughFundsError{
			CurrentBalance: u.balance,
			Requested:      amount,
		}
	}

	senderTx := Transaction{
		Counterparty: counterparty,
		BalanceDelta: -amount,
		Comment:      comment,
	}
	receiverTx := Transaction{
		Counterparty: u,
		BalanceDelta: amount,
		Comment:      comment,
	}

	u.transactions = append(u.transactions, senderTx)
	counterparty.transactions = append(counterparty.transactions, receiverTx)
	u.balance -= amount
	counterparty.balance += amount

	u.notifySubscribersLocked(senderTx)
	counterparty.notifySubscribersLocked(receiverTx)

	return nil
}

func (u *User) notifySubscribersLocked(tx Transaction) {
	for _, ch := range u.subscribers {
		select {
		case ch <- tx:
		default:
		}
	}
}

func (u *User) SnapshotTransactions(n int) ([]Transaction, int) {
	u.mu.RLock()
	defer u.mu.RUnlock()

	return u.snapshotLocked(n), u.balance
}

func (u *User) snapshotLocked(n int) []Transaction {
	if n <= 0 || len(u.transactions) == 0 {
		return nil
	}

	start := 0
	if n < len(u.transactions) {
		start = len(u.transactions) - n
	}

	count := len(u.transactions) - start
	snapshot := make([]Transaction, count)
	copy(snapshot, u.transactions[start:])
	return snapshot
}

func (u *User) Monitor(n int) (snapshot []Transaction, balance int, updates <-chan Transaction, unsubscribe func()) {
	u.mu.Lock()
	defer u.mu.Unlock()

	snapshot = u.snapshotLocked(n)
	balance = u.balance

	id := u.nextSubID
	u.nextSubID++

	ch := make(chan Transaction, monitorBufferSize)
	u.subscribers[id] = ch

	var once sync.Once
	unsubscribe = func() {
		once.Do(func() {
			u.mu.Lock()
			defer u.mu.Unlock()
			if subCh, ok := u.subscribers[id]; ok {
				delete(u.subscribers, id)
				close(subCh)
			}
		})
	}

	return snapshot, balance, ch, unsubscribe
}

type Ledger struct {
	mu    sync.RWMutex
	users map[string]*User
}

func NewLedger() *Ledger {
	return &Ledger{
		users: make(map[string]*User),
	}
}

func (l *Ledger) GetOrCreateUser(username string) *User {
	l.mu.RLock()
	if u, ok := l.users[username]; ok {
		l.mu.RUnlock()
		return u
	}
	l.mu.RUnlock()

	l.mu.Lock()
	defer l.mu.Unlock()

	if u, ok := l.users[username]; ok {
		return u
	}

	u := newUser(username)
	l.users[username] = u
	return u
}
