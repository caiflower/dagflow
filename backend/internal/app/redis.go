package app

import (
	"github.com/alicebob/miniredis/v2"
	"github.com/caiflower/common-tools/global"
	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/internal/config"
)

func initRedis() v2.RedisClient {
	var redisClient v2.RedisClient
	if config.Prop.RedisEmbedded {
		mr, err := miniredis.Run()
		if err != nil {
			logger.Errorf("failed to start embedded miniredis: %v", err)
			panic(err)
		}
		redisClient, err = v2.NewRedisClient(v2.Config{
			Addrs: []string{mr.Addr()},
		})
		if err != nil {
			logger.Errorf("failed to create embedded Redis client: %v", err)
			panic(err)
		}
		// Close embedded miniredis after redisClient (order 1000).
		global.DefaultResourceManger.AddWithOrder(mr, 1100)

		logger.Infof("NodeRegistry using embedded miniredis at %s", mr.Addr())
	} else {
		redisCfg := config.DefaultConfig.GetRedisConfigByName("dagflow")
		if redisCfg == nil {
			panic("redis config 'dagflow' not found in default.yaml")
		}
		var err error
		redisClient, err = v2.NewRedisClient(*redisCfg)
		if err != nil {
			logger.Errorf("failed to create Redis client: %v", err)
			panic(err)
		}
		logger.Infof("NodeRegistry initialized with Redis at %v", redisCfg.Addrs)
	}

	redisClient.AddHook(ctotel.NewTracingHook())
	return redisClient
}
