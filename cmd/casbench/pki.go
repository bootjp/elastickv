package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
)

type experimentNode struct {
	Name     string `json:"name"`
	Address  string `json:"address"`
	MemberID string `json:"member_id"`
}

type experiment struct {
	Cluster   string           `json:"cluster_uuid"`
	Operation string           `json:"operation_id"`
	Nodes     []experimentNode `json:"nodes"`
}

func privateFile(path string, data []byte) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	f, err := root.OpenFile(filepath.Base(path), os.O_CREATE|os.O_EXCL|os.O_WRONLY, privateFileMode)
	if err != nil {
		return errors.WithStack(err)
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil {
		return errors.WithStack(writeErr)
	}
	return errors.WithStack(closeErr)
}

const privateFileMode = 0o600
const privateDirectoryMode = 0o700
const voterCount = 3
const certificateLifetime = 48 * time.Hour
const firstLeafSerial = 2

func privateDirectory(path string) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	return errors.WithStack(root.Mkdir(filepath.Base(path), privateDirectoryMode))
}

func privateJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return errors.WithStack(err)
	}
	return privateFile(path, data)
}

func preparePKI(addresses, output, remote string) error {
	if output == "" || !filepath.IsAbs(remote) {
		return fmt.Errorf("output and absolute remote-root are required")
	}
	hosts, err := validateVoters(addresses)
	if err != nil {
		return err
	}
	return prepareVoterPKI(hosts, output, remote)
}

func validateVoters(addresses string) ([]string, error) {
	hosts := strings.Split(addresses, ",")
	if len(hosts) != voterCount {
		return nil, fmt.Errorf("exactly three voter addresses are required")
	}
	seen := make(map[string]bool)
	for _, address := range hosts {
		host, port, err := net.SplitHostPort(address)
		if err != nil || net.ParseIP(host) == nil || seen[address] {
			return nil, fmt.Errorf("distinct numeric voter addresses are required: %q", address)
		}
		parsed, err := strconv.ParseUint(port, 10, 16)
		if err != nil || parsed == 0 {
			return nil, fmt.Errorf("invalid voter port: %q", address)
		}
		seen[address] = true
	}
	return hosts, nil
}

func prepareVoterPKI(hosts []string, output, remote string) error {
	if err := privateDirectory(output); err != nil {
		return errors.WithStack(err)
	}
	authority, err := newBenchmarkAuthority()
	if err != nil {
		return err
	}
	var cluster, operation, token [16]byte
	for _, target := range [][]byte{cluster[:], operation[:], token[:]} {
		if _, err := rand.Read(target); err != nil {
			return errors.WithStack(err)
		}
	}
	clusterName := fmt.Sprintf("%x-%x-%x-%x-%x", cluster[:4], cluster[4:6], cluster[6:8], cluster[8:10], cluster[10:])
	exp := experiment{Cluster: clusterName, Operation: hex.EncodeToString(operation[:])}
	members := make([]clusterbootstrap.BootstrapPeerMemberJSON, 0, len(hosts))
	pins := clusterbootstrap.BootstrapObservationPinsJSON{Version: 1, Cluster: clusterName, Group: "1",
		Minimum: clusterbootstrap.BootstrapBaselineMinimumJSON{Entry: 1, Snapshot: 1, Session: 1}}
	configs := make([]clusterbootstrap.BootstrapPeerJSON, 0, len(hosts))
	for index, address := range hosts {
		name := fmt.Sprintf("n%d", index+1)
		id := etcd.DeriveNodeID(name)
		pin, err := authority.writeVoter(output, name, address, index, token[:])
		if err != nil {
			return err
		}
		members = append(members, clusterbootstrap.BootstrapPeerMemberJSON{ID: id, Address: address, Key: pin, Groups: []uint64{1}})
		pins.Members = append(pins.Members, clusterbootstrap.BootstrapBaselineMemberJSON{ID: strconv.FormatUint(id, 10), Address: address, Key: pin, Roles: []string{"voter"}})
		configs = append(configs, clusterbootstrap.BootstrapPeerJSON{Cluster: clusterName, Local: id, CA: filepath.Join(remote, "ca.pem"),
			Cert: filepath.Join(remote, "node.crt"), Key: filepath.Join(remote, "node.key"), StartupTokenFile: filepath.Join(remote, "startup-token")})
		exp.Nodes = append(exp.Nodes, experimentNode{Name: name, Address: address, MemberID: strconv.FormatUint(id, 10)})
	}
	if err := writeVoterConfigs(output, remote, exp, members, configs); err != nil {
		return err
	}
	if err := privateJSON(filepath.Join(output, "pins.json"), pins); err != nil {
		return errors.WithStack(err)
	}
	return privateJSON(filepath.Join(output, "experiment.json"), exp)
}

func writeVoterConfigs(output, remote string, exp experiment, members []clusterbootstrap.BootstrapPeerMemberJSON, configs []clusterbootstrap.BootstrapPeerJSON) error {
	for index := range configs {
		configs[index].Members = members
		if err := privateJSON(filepath.Join(output, exp.Nodes[index].Name, "group-1.json"), configs[index]); err != nil {
			return errors.WithStack(err)
		}
		configs[index].ActivationFile = filepath.Join(remote, "activation.bin")
		if err := privateJSON(filepath.Join(output, exp.Nodes[index].Name, "group-1.protected.json"), configs[index]); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

type benchmarkAuthority struct {
	cert *x509.Certificate
	key  ed25519.PrivateKey
	pem  []byte
}

func newBenchmarkAuthority() (*benchmarkAuthority, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "elkv-cas-benchmark"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(certificateLifetime), IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &benchmarkAuthority{cert: ca, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}, nil
}

func (a *benchmarkAuthority) writeVoter(output, name, address string, index int, token []byte) (string, error) {
	host, _, _ := net.SplitHostPort(address)
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", errors.WithStack(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(index + firstLeafSerial)), Subject: pkix.Name{CommonName: name},
		DNSNames: []string{name, "localhost"}, IPAddresses: []net.IP{net.ParseIP(host), net.ParseIP("127.0.0.1")},
		NotBefore: a.cert.NotBefore, NotAfter: a.cert.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, a.cert, public, a.key)
	if err != nil {
		return "", errors.WithStack(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return "", errors.WithStack(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return "", errors.WithStack(err)
	}
	var admin [sha256.Size]byte
	if _, err := rand.Read(admin[:]); err != nil {
		return "", errors.WithStack(err)
	}
	directory := filepath.Join(output, name)
	if err := privateDirectory(directory); err != nil {
		return "", err
	}
	for filename, body := range map[string][]byte{"ca.pem": a.pem, "node.crt": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		"node.key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), "startup-token": []byte(hex.EncodeToString(token)),
		"admin-token": []byte(hex.EncodeToString(admin[:]))} {
		if err := privateFile(filepath.Join(directory, filename), body); err != nil {
			return "", err
		}
	}
	digest := sha256.Sum256(parsed.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(digest[:]), nil
}
