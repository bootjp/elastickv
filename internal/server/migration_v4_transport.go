package server

import (
	"github.com/bootjp/elastickv/adapter"
	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/grpc"
)

func registerMigrationV4Server(gs grpc.ServiceRegistrar, migrationToken string) {
	// Protected bootstrap still requires an explicit peer-session method
	// descriptor before these RPCs can reach the adapter on native transports.
	pb.RegisterMigrationV4Server(gs, adapter.NewMigrationV4Server(migrationToken))
}
