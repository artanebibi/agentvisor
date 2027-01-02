package replication

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const pingInterval = 5 * time.Second

func load(dir string) (*tls.Certificate, *x509.CertPool, error) {
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return nil, nil, err
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, nil, errors.New("ca.crt holds no certificate")
	}
	return &pair, pool, nil
}

func ServerTLS(dir string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			pair, pool, err := load(dir)
			if err != nil {
				return nil, err
			}
			return &tls.Config{
				MinVersion:   tls.VersionTLS13,
				Certificates: []tls.Certificate{*pair},
				ClientCAs:    pool,
				ClientAuth:   tls.RequireAndVerifyClientCert,
				NextProtos:   []string{"h2", "http/1.1"},
			}, nil
		},
	}
}

func ClientTLS(dir string) (*tls.Config, error) {
	_, pool, err := load(dir)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			pair, _, err := load(dir)
			return pair, err
		},
	}, nil
}

func ClusterName(dir string) (string, error) {
	pair, _, err := load(dir)
	if err != nil {
		return "", err
	}
	certificate, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return "", err
	}
	return certificate.Subject.CommonName, nil
}

func NewClient(endpoint, peer, dir string) (*Client, error) {
	config, err := ClientTLS(dir)
	if err != nil {
		return nil, err
	}
	config.VerifyConnection = func(state tls.ConnectionState) error {
		return isPeer(state.PeerCertificates, peer)
	}
	return &Client{Endpoint: endpoint, HTTP: &http.Client{Transport: &http.Transport{
		TLSClientConfig: config, ForceAttemptHTTP2: true, IdleConnTimeout: time.Minute,
		HTTP2: &http.HTTP2Config{SendPingTimeout: pingInterval, PingTimeout: pingInterval},
	}}}, nil
}

func CallerIs(peer func() string) func(*http.Request) (string, error) {
	return func(r *http.Request) (string, error) {
		name := peer()
		if name == "" {
			return "", errors.New("this cluster has no peer yet")
		}
		if r.TLS == nil {
			return "", errors.New("a client certificate is required")
		}
		return name, isPeer(r.TLS.PeerCertificates, name)
	}
}

func isPeer(certificates []*x509.Certificate, peer string) error {
	if len(certificates) == 0 || certificates[0].Subject.CommonName != peer {
		return fmt.Errorf("the certificate does not belong to cluster %s", peer)
	}
	return nil
}
