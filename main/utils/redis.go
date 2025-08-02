package utils

import "github.com/redis/go-redis/v9"

type RedisConnection struct {
	Addr string
}

func NewRedisConnection(addr string) *RedisConnection {
	return &RedisConnection{Addr: addr}
}

func (conn *RedisConnection) Connect() (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
		Addr: conn.Addr,
	})

	return client, nil
}
