package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/pashagolub/pgxmock/v4"
)

func TestWithTxAndTxFromContextRoundTrip(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()

	tx, err := mock.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	ctx := WithTx(context.Background(), tx)
	got, ok := TxFromContext(ctx)
	if !ok {
		t.Fatal("TxFromContext() ok = false, want true")
	}
	if got == nil {
		t.Fatal("TxFromContext() tx = nil, want non-nil")
	}
}

func TestTxFromContextWithoutTx(t *testing.T) {
	_, ok := TxFromContext(context.Background())
	if ok {
		t.Fatal("TxFromContext() ok = true, want false")
	}
}

func TestTxFromContextWithNilTx(t *testing.T) {
	ctx := WithTx(context.Background(), nil)
	tx, ok := TxFromContext(ctx)
	if ok {
		t.Fatal("TxFromContext() ok = true, want false for nil tx")
	}
	if tx != nil {
		t.Fatal("TxFromContext() tx != nil, want nil")
	}
}

func TestInTxCommitsOnSuccess(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectCommit()

	var sawTx bool
	err = InTx(context.Background(), mock, func(ctx context.Context) error {
		_, ok := TxFromContext(ctx)
		sawTx = ok
		return nil
	})
	if err != nil {
		t.Fatalf("InTx() error = %v", err)
	}
	if !sawTx {
		t.Fatal("InTx() fn did not see the ambient tx via TxFromContext")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestInTxRollsBackOnError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectRollback()

	wantErr := errors.New("boom")
	err = InTx(context.Background(), mock, func(context.Context) error {
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("InTx() error = %v, want %v", err, wantErr)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestInTxRollsBackAndRepanics(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin()
	mock.ExpectRollback()

	defer func() {
		if r := recover(); r == nil {
			t.Fatal("InTx() did not re-panic, want panic")
		}
	}()

	_ = InTx(context.Background(), mock, func(context.Context) error {
		panic("boom")
	})
}

func TestInTxPropagatesBeginError(t *testing.T) {
	mock, err := pgxmock.NewPool()
	if err != nil {
		t.Fatal(err)
	}
	defer mock.Close()

	mock.ExpectBegin().WillReturnError(errors.New("begin failed"))

	err = InTx(context.Background(), mock, func(context.Context) error {
		t.Fatal("fn should not run when Begin fails")
		return nil
	})
	if err == nil {
		t.Fatal("InTx() error = nil, want begin error")
	}
}
