package app

import (
	"testing"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/global"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/provider/remoteexec"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
	kafkatransport "github.com/caiflower/dagflow/internal/transport/kafka"
	"github.com/stretchr/testify/assert"
)

// TestShutdownOrder verifies that resources close from ingress to downstream dependencies.
func TestShutdownOrder(t *testing.T) {
	var grpcDaemon global.ResourceWithOrder = grpctransport.NewGrpcServer(grpctransport.ServerDeps{})
	var kafkaDaemon global.ResourceWithOrder = kafkatransport.NewKafkaSubmitDaemon(config.KafkaSubmitConfig{}, nil)
	var taskxDaemon global.ResourceWithOrder = NewTaskxDaemon()
	var connPool global.ResourceWithOrder = remoteexec.NewConnPool()
	var dbClient global.ResourceWithOrder = &dbv1.Client{}

	assert.Less(t, global.OrderHTTPServer, grpcDaemon.Order())
	assert.Less(t, grpcDaemon.Order(), kafkaDaemon.Order())
	assert.Less(t, kafkaDaemon.Order(), taskxDaemon.Order())
	assert.Less(t, taskxDaemon.Order(), connPool.Order())
	assert.Less(t, connPool.Order(), dbClient.Order())
	assert.Less(t, dbClient.Order(), global.OrderOTel)
}

// TestGrpcServerCloseBeforeStart verifies Close is safe when Start was not called.
func TestGrpcServerCloseBeforeStart(t *testing.T) {
	assert.NotPanics(t, func() {
		grpctransport.NewGrpcServer(grpctransport.ServerDeps{}).Close()
	})
}

// TestTaskxDaemonCloseBeforeStart verifies Close is safe when Cluster is nil.
func TestTaskxDaemonCloseBeforeStart(t *testing.T) {
	assert.NotPanics(t, func() {
		(&TaskxDaemon{}).Close()
	})
}

// TestKafkaSubmitDaemonCloseBeforeStart verifies Close is safe when not started.
func TestKafkaSubmitDaemonCloseBeforeStart(t *testing.T) {
	assert.NotPanics(t, func() {
		kafkatransport.NewKafkaSubmitDaemon(config.KafkaSubmitConfig{}, nil).Close()
	})
}
