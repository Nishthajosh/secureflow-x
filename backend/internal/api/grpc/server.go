package grpc

import (
"google.golang.org/grpc"
"go.uber.org/zap"
)

type GRPCServer struct {
server *grpc.Server
logger *zap.Logger
}

func NewGRPCServer(logger *zap.Logger) *GRPCServer {
return &GRPCServer{
server: grpc.NewServer(),
logger: logger,
}
}

func (s *GRPCServer) Start(addr string) error {
s.logger.Info("gRPC server would start here", zap.String("addr", addr))
return nil
}
