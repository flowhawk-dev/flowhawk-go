package flowhawk

import (
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
)

// gRPC: spans for every call, named by its method (orders.v1.Orders/PlaceOrder) with rpc.service and rpc.method,
// so a flow step can match an RPC (`where: {rpc.method: PlaceOrder}`), and the flow carried to the next service:
//
//	srv := grpc.NewServer(flowhawk.GRPCServer())
//	conn, err := grpc.NewClient(addr, flowhawk.GRPCClient(), grpc.WithTransportCredentials(creds))

// GRPCServer traces incoming calls.
func GRPCServer(opts ...otelgrpc.Option) grpc.ServerOption {
	return grpc.StatsHandler(otelgrpc.NewServerHandler(opts...))
}

// GRPCClient traces outgoing calls and carries the trace and flow.
func GRPCClient(opts ...otelgrpc.Option) grpc.DialOption {
	return grpc.WithStatsHandler(otelgrpc.NewClientHandler(opts...))
}
