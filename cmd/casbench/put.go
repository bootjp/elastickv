package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
)

func putCommand(fs *flag.FlagSet, args []string) error {
	address := fs.String("endpoint", "", "leader endpoint")
	directory := fs.String("tls-dir", "", "verified TLS material directory")
	key := fs.String("key", "bench1535/bootstrap", "isolated benchmark key")
	value := fs.String("value", "accepted-baseline", "baseline value")
	if err := fs.Parse(args); err != nil {
		return errors.WithStack(err)
	}
	if !strings.HasPrefix(*key, "bench1535/") || len(*key) > 256 || len(*value) > 16*1024 {
		return fmt.Errorf("invalid benchmark key/value")
	}
	return baselinePut(*address, *directory, *key, *value)
}

func baselinePut(address, directory, key, value string) error {
	options, err := clientOptions(directory, false)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("passthrough:///"+address, options...)
	if err != nil {
		return errors.WithStack(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	response, err := pb.NewTransactionalKVClient(conn).Put(ctx, &pb.PutRequest{Key: []byte(key), Value: []byte(value)})
	if err != nil {
		return errors.WithStack(err)
	}
	if !response.Success || response.CommitIndex == 0 {
		return fmt.Errorf("put lacks a committed acknowledgment")
	}
	encoded, err := protojson.Marshal(response)
	if err != nil {
		return errors.WithStack(err)
	}
	_, err = fmt.Fprintln(os.Stdout, string(encoded))
	return errors.WithStack(err)
}
