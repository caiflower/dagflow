module github.com/caiflower/dagflow/examples

go 1.24.0

require github.com/caiflower/dagflow/clients/go v0.0.0

require (
	github.com/caiflower/dagflow v0.0.0 // indirect
	golang.org/x/net v0.49.0 // indirect
	golang.org/x/sys v0.41.0 // indirect
	golang.org/x/text v0.34.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20251202230838-ff82c1b0f217 // indirect
	google.golang.org/grpc v1.79.3 // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

replace (
	github.com/caiflower/dagflow => ../backend
	github.com/caiflower/dagflow/clients/go => ../clients/go
)
