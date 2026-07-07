package idempotency

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const keyPrefix = "idempotency:"
const ttl = 24 * time.Hour

type Store struct {
	rdb *redis.Client
}

func NewStore(rdb *redis.Client) *Store {
	return &Store{rdb: rdb}
}

func (s *Store) GetOrderID(ctx context.Context, key string) (int64, bool, error) {
	if key == "" {
		return 0, false, nil
	}
	val, err := s.rdb.Get(ctx, keyPrefix+key).Result()
	if err == redis.Nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("idempotency get: %w", err)
	}
	var orderID int64
	if err := json.Unmarshal([]byte(val), &orderID); err != nil {
		return 0, false, err
	}
	return orderID, true, nil
}

func (s *Store) Save(ctx context.Context, key string, orderID int64) error {
	if key == "" {
		return nil
	}
	data, err := json.Marshal(orderID)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, keyPrefix+key, data, ttl).Err()
}
