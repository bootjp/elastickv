package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"
)

const setupTimeout = 30 * time.Second

func clientOptions(directory string, plaintext bool) ([]grpc.DialOption, error) {
	var transport credentials.TransportCredentials
	if plaintext {
		if directory != "" {
			return nil, fmt.Errorf("plaintext cannot be combined with TLS credentials")
		}
		transport = insecure.NewCredentials()
	} else {
		verified, err := verifiedClientCredentials(directory)
		if err != nil {
			return nil, err
		}
		transport = verified
	}
	return []grpc.DialOption{grpc.WithTransportCredentials(transport), grpc.WithDisableRetry()}, nil
}

func verifiedClientCredentials(directory string) (credentials.TransportCredentials, error) {
	if directory == "" {
		return nil, fmt.Errorf("TLS directory is required")
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer root.Close()
	ca, err := root.ReadFile("ca.pem")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	cert, err := root.ReadFile("node.crt")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	key, err := root.ReadFile("node.key")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("invalid benchmark CA")
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return credentials.NewTLS(&tls.Config{RootCAs: roots, Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13}), nil
}

type probeResult struct {
	Leader string                     `json:"leader"`
	Nodes  map[string]json.RawMessage `json:"nodes"`
}

func probeCluster(addresses, directory string, plaintext bool, output io.Writer) error {
	hosts, err := validateVoters(addresses)
	if err != nil {
		return err
	}
	options, err := clientOptions(directory, plaintext)
	if err != nil {
		return err
	}
	result := probeResult{Nodes: make(map[string]json.RawMessage)}
	for _, address := range hosts {
		status, err := probeNode(address, options)
		if err != nil {
			return fmt.Errorf("%s: %w", address, err)
		}
		encoded, err := protojson.Marshal(status)
		if err != nil {
			return errors.WithStack(err)
		}
		result.Nodes[address] = encoded
		if status.State == pb.RaftAdminState_RAFT_ADMIN_STATE_LEADER {
			if result.Leader != "" {
				return fmt.Errorf("multiple observed leaders")
			}
			result.Leader = address
		}
	}
	if result.Leader == "" {
		return fmt.Errorf("no observed leader")
	}
	return errors.WithStack(json.NewEncoder(output).Encode(result))
}

func probeNode(address string, options []grpc.DialOption) (*pb.RaftAdminStatusResponse, error) {
	conn, err := grpc.NewClient("passthrough:///"+strings.TrimSpace(address), options...)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	status, err := pb.NewRaftAdminClient(conn).Status(ctx, &pb.RaftAdminStatusRequest{})
	return status, errors.WithStack(err)
}
