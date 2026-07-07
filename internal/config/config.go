package config

import (
	"time"

	"github.com/ezhigval/go-toolkit/config"
)

type Config struct {
	Port      string `env:"PORT" envDefault:"8085"`
	LogLevel  string `env:"LOG_LEVEL" envDefault:"info"`
	LogFormat string `env:"LOG_FORMAT" envDefault:"json"`

	DatabaseURL string `env:"DATABASE_URL,required"`

	RedisAddr     string `env:"REDIS_ADDR" envDefault:"localhost:6379"`
	RedisPassword string `env:"REDIS_PASSWORD"`
	RedisDB       int    `env:"REDIS_DB" envDefault:"0"`

	KafkaBrokers       []string      `env:"KAFKA_BROKERS" envDefault:"localhost:9092"`
	KafkaTopicOrders   string        `env:"KAFKA_TOPIC_ORDERS" envDefault:"orders.events"`
	KafkaConsumerGroup string        `env:"KAFKA_CONSUMER_GROUP" envDefault:"order-service"`
	OutboxPollInterval time.Duration `env:"OUTBOX_POLL_INTERVAL" envDefault:"2s"`

	EnableWorker bool `env:"ENABLE_WORKER" envDefault:"true"`
}

func MustLoad() Config {
	return config.MustLoad[Config]()
}
