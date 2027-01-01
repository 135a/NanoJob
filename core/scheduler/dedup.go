package scheduler

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

const defaultExecDedupTTL = 24 * time.Hour

// ExecDeduper 对确定性 execID（jobID:slot）做分布式去重，避免多执行器轮询场景下
// 同一执行批次被重复派发到不同执行器节点。
type ExecDeduper interface {
	Acquire(ctx context.Context, execID string) (bool, error)
}

// RedisDeduper 基于 Redis SETNX + TTL 的分布式 execID 去重实现。
type RedisDeduper struct {
	client *redis.Client
	prefix string
	ttl    time.Duration
}

// NewRedisDeduper 创建 Redis 分布式去重器。ttl <= 0 时默认保留 24 小时。
func NewRedisDeduper(client *redis.Client, ttl time.Duration) *RedisDeduper {
	if ttl <= 0 {
		ttl = defaultExecDedupTTL
	}
	return &RedisDeduper{
		client: client,
		prefix: "nanojob:exec:dedup:",
		ttl:    ttl,
	}
}

// Acquire 原子抢占 execID 的执行权；首次返回 true，重复返回 false。
func (d *RedisDeduper) Acquire(ctx context.Context, execID string) (bool, error) {
	if d == nil || d.client == nil || execID == "" {
		return true, nil
	}
	return d.client.SetNX(ctx, d.prefix+execID, "1", d.ttl).Result()
}
