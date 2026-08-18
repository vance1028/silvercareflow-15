package repository

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type TransactionPolicy struct {
	Timeout       time.Duration
	Serializable  bool
	RetryAttempts int
}

func (p TransactionPolicy) Validate() error {
	if p.Timeout <= 0 {
		return fmt.Errorf("transaction timeout must be positive")
	}
	if p.RetryAttempts < 1 {
		return fmt.Errorf("transaction retry attempts must be positive")
	}
	return nil
}

func (p *Postgres) RunWithPolicy(ctx context.Context, policy TransactionPolicy, fn func(Repository) error) error {
	if err := policy.Validate(); err != nil {
		return err
	}
	for attempt := 1; attempt <= policy.RetryAttempts; attempt++ {
		transactionCtx, cancel := context.WithTimeout(ctx, policy.Timeout)
		var err error
		if policy.Serializable {
			err = p.InSerializable(transactionCtx, fn)
		} else {
			err = p.InTx(transactionCtx, fn)
		}
		cancel()
		if err == nil {
			return nil
		}
		if !retryableTransactionError(err) || attempt == policy.RetryAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 10 * time.Millisecond):
		}
	}
	return fmt.Errorf("transaction policy exhausted")
}

func retryableTransactionError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "serialization") ||
		strings.Contains(message, "deadlock") ||
		strings.Contains(message, "retry transaction")
}
