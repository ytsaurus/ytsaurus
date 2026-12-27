package bus

import (
	"bytes"
	"cmp"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/crc64"
	"go.ytsaurus.tech/yt/go/guid"
)

func unixSocketPath(t testing.TB) string {
	t.Helper()
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("The C++ bus does not support Unix sockets on this platform")
	}
	// Keep the socket path short even under a long test directory.
	t.Chdir(t.TempDir())
	return "bus.sock"
}

func connPair(t testing.TB, network string) (net.Conn, net.Conn) {
	t.Helper()
	addr := "127.0.0.1:0"
	if network == "unix" {
		addr = unixSocketPath(t)
	}
	lsn, err := net.Listen(network, addr)
	require.NoError(t, err)
	defer func() { _ = lsn.Close() }()

	a, err := net.Dial(network, lsn.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close() })
	b, err := lsn.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	return a, b
}

// Generate self-signed ECDSA certificate for localhost, same as:
// openssl req -x509 -newkey ec:<(openssl ecparam -name prime256v1)
// -keyout key.pem -out cert.pem -days 1 -noenc -subj "/CN=localhost"
// -addext "subjectAltName=DNS:localhost,IP:127.0.0.1"
// -addext "extendedKeyUsage=serverAuth,clientAuth"
func generateSelfSignedECDSA() ([]byte, []byte, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}

	certTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, certTemplate, certTemplate, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, err
	}

	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, nil, err
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

func generateSelfSignedRSA() ([]byte, []byte, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, nil, err
	}

	certTemplate := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now(),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &certTemplate, &certTemplate, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, err
	}

	keyDER := x509.MarshalPKCS1PrivateKey(priv)

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

func TestBusPingPong(t *testing.T) {
	a, b := connPair(t, "tcp")

	busA := NewBus(a, Options{})
	busB := NewBus(b, Options{})

	message := [][]byte{
		[]byte("ping"),
		[]byte("pong"),
		[]byte(""),
		nil,
	}

	err := busA.Send(guid.New(), message, &busSendOptions{})
	require.NoError(t, err)

	transferred, err := busB.Receive()
	require.NoError(t, err)
	require.Equal(t, packetMessage, transferred.fixHeader.typ)
	require.Equal(t, message, transferred.parts)
}

func TestBusReceiveChecksums(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			testBusReceiveChecksums(t, network)
		})
	}
}

func testBusReceiveChecksums(t *testing.T, network string) {
	body, attachment := []byte("body"), []byte("attachment")
	bodyCRC, attachmentCRC := crc64.Checksum(body), crc64.Checksum(attachment)
	header := fixedHeader{signature: packetSignature, typ: packetMessage, partCount: 2}
	variable := func(first, second uint64, computeCRC bool) []byte {
		h := variableHeader{
			sizes:     []uint32{uint32(len(body)), uint32(len(attachment))},
			checksums: []uint64{first, second},
		}
		return h.data(computeCRC)
	}
	badFixed := header.data(true)
	badFixed[len(badFixed)-1] ^= 1
	badVariable := variable(bodyCRC, attachmentCRC, true)
	badVariable[len(badVariable)-1] ^= 1

	for _, test := range []struct {
		name            string
		fixed, variable []byte
		wantErr         string
	}{
		{"MissingFixedHeader", header.data(false), variable(bodyCRC, attachmentCRC, true), ""},
		{"MissingVariableHeader", header.data(true), variable(bodyCRC, attachmentCRC, false), ""},
		{"MissingAttachment", header.data(true), variable(bodyCRC, 0, true), ""},
		{"InvalidFixedHeader", badFixed, variable(bodyCRC, attachmentCRC, true), "fixed header checksum mismatch"},
		{"InvalidVariableHeader", header.data(true), badVariable, "variable header checksum mismatch"},
		{"InvalidBody", header.data(true), variable(bodyCRC^1, 0, true), "part checksum mismatch"},
		{"InvalidAttachment", header.data(false), variable(bodyCRC, attachmentCRC^1, false), "part checksum mismatch"},
		{"InvalidAttachmentAfterMissingBodyChecksum", header.data(true), variable(0, attachmentCRC^1, true), "part checksum mismatch"},
	} {
		t.Run(test.name, func(t *testing.T) {
			a, b := connPair(t, network)
			bufs := net.Buffers{test.fixed, test.variable, body, attachment}
			_, err := bufs.WriteTo(a)
			require.NoError(t, err)
			msg, err := NewBus(b, Options{}).Receive()
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, [][]byte{body, attachment}, msg.parts)
		})
	}
}

func requirePacketChecksums(t *testing.T, msg busMsg, network string) {
	t.Helper()
	// Receive already verifies every nonzero checksum.
	require.Equal(t, network == "unix", msg.fixHeader.checksum == nullChecksum)
	if msg.fixHeader.isVariablePacket() {
		require.Equal(t, network == "unix", msg.varHeader.headerChecksum == nullChecksum)
		for i, part := range msg.parts {
			var expected uint64
			if network == "tcp" {
				expected = crc64.Checksum(part)
			}
			require.Equal(t, expected, msg.varHeader.checksums[i])
		}
	}
}

func TestBusSendChecksums(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			a, b := connPair(t, network)
			// A listener may wrap the connection, e.g. for buffered reads.
			client := NewBus(a, Options{})
			server := NewBus(struct{ net.Conn }{b}, Options{})

			receive := func(bus *Bus, typ packetType) busMsg {
				t.Helper()
				msg, err := bus.Receive()
				require.NoError(t, err)
				require.Equal(t, typ, msg.fixHeader.typ)
				requirePacketChecksums(t, msg, network)
				return msg
			}

			require.NoError(t, client.sendHandshake())
			receive(server, packetMessage)
			require.NoError(t, server.sendSSLAck())
			receive(client, packetSSLAck)

			parts := [][]byte{[]byte("body"), []byte("attachment"), {}, nil}
			id := guid.New()
			require.NoError(t, server.Send(id, parts, &busSendOptions{DeliveryTrackingLevel: DeliveryTrackingLevelFull}))
			require.Equal(t, parts, receive(client, packetMessage).parts)
			require.NoError(t, client.sendAck(id))
			require.Equal(t, id, receive(server, packetAck).fixHeader.packetID)
		})
	}
}

// Use the same transport in both cases to isolate the cost of generating and
// verifying checksums. Each iteration transfers one message in one direction.
func BenchmarkBusUnixChecksums(b *testing.B) {
	for _, size := range []int{512, 4 << 10, 1 << 20, 110 << 20, 511 << 20} {
		for _, checksums := range []bool{true, false} {
			b.Run(fmt.Sprintf("bytes=%d/crc=%t", size, checksums), func(b *testing.B) {
				a, c := connPair(b, "unix")
				sender := NewBus(a, Options{})
				receiver := NewBus(c, Options{})
				sender.generateChecksums = checksums
				parts := [][]byte{bytes.Repeat([]byte{1}, size)}
				id := guid.New()
				done := make(chan error, 1)

				b.ReportAllocs()
				b.SetBytes(int64(size))
				b.ResetTimer()
				go func() {
					defer receiver.Close()
					for range b.N {
						if _, err := receiver.Receive(); err != nil {
							done <- err
							return
						}
					}
					done <- nil
				}()
				for range b.N {
					if err := sender.Send(id, parts, &busSendOptions{}); err != nil {
						b.Fatal(err)
					}
				}
				require.NoError(b, <-done)
			})
		}
	}
}

func TestBusEncryptionHandshake(t *testing.T) {
	certPEM, keyPEM, err := generateSelfSignedECDSA()
	require.NoError(t, err)

	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)

	rootCAs := x509.NewCertPool()
	certOk := rootCAs.AppendCertsFromPEM(certPEM)
	require.True(t, certOk)

	tlsClientConfig := tls.Config{
		ServerName:   "localhost",
		RootCAs:      rootCAs,
		Certificates: []tls.Certificate{certificate},
	}
	tlsServerConfig := tls.Config{
		Certificates: []tls.Certificate{certificate},
	}

	testClientInitiates := func(t *testing.T, clientOpts, serverOpts Options) {
		t.Helper()
		// With no socket buffers, a premature server handshake or SSL ACK
		// blocks both writers. The C++ client initiates both exchanges.
		a, b := net.Pipe()
		defer a.Close()
		defer b.Close()
		require.NoError(t, a.SetDeadline(time.Now().Add(5*time.Second)))
		require.NoError(t, b.SetDeadline(time.Now().Add(5*time.Second)))
		client := NewBus(a, clientOpts)
		server := NewBus(b, serverOpts)

		done := make(chan error, 1)
		go func() { done <- server.establishEncryption(true) }()
		require.NoError(t, client.establishEncryption(false))
		require.NoError(t, <-done)
	}

	t.Run("ClientInitiatesPlaintext", func(t *testing.T) {
		testClientInitiates(t, Options{}, Options{})
	})
	t.Run("ClientInitiatesTLS", func(t *testing.T) {
		testClientInitiates(t,
			Options{EncryptionMode: EncryptionModeOptional, TLSConfig: &tlsClientConfig},
			Options{EncryptionMode: EncryptionModeRequired, TLSConfig: &tlsServerConfig})
	})

	tests := []struct {
		name                   string
		encryptedConn          bool
		handshakeFailure       bool
		clientOpts, serverOpts Options
	}{
		{"Default-Default", false, false, Options{}, Options{}},
		{"Default-Disabled", false, false, Options{}, Options{EncryptionMode: EncryptionModeDisabled}},
		{"Default-Optional", false, false, Options{}, Options{EncryptionMode: EncryptionModeOptional}},
		{"Default-Required", false, true, Options{}, Options{EncryptionMode: EncryptionModeRequired}},
		{"Disabled-Optional", false, false,
			Options{EncryptionMode: EncryptionModeDisabled},
			Options{EncryptionMode: EncryptionModeOptional}},
		{"Disabled-Required", false, true,
			Options{EncryptionMode: EncryptionModeDisabled},
			Options{EncryptionMode: EncryptionModeRequired}},
		{"Optional-Optional", false, false,
			Options{EncryptionMode: EncryptionModeOptional},
			Options{EncryptionMode: EncryptionModeOptional}},
		{"Optional-Required", true, false,
			Options{EncryptionMode: EncryptionModeOptional, TLSConfig: &tlsClientConfig},
			Options{EncryptionMode: EncryptionModeRequired, TLSConfig: &tlsServerConfig}},
		{"Required-Required", true, false,
			Options{EncryptionMode: EncryptionModeRequired, TLSConfig: &tlsClientConfig},
			Options{EncryptionMode: EncryptionModeRequired, TLSConfig: &tlsServerConfig}},
		{"UnixSocket", true, false,
			Options{Network: "unix", EncryptionMode: EncryptionModeRequired, TLSConfig: &tlsClientConfig},
			Options{EncryptionMode: EncryptionModeRequired, TLSConfig: &tlsServerConfig}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			network := cmp.Or(test.clientOpts.Network, "tcp")
			a, b := connPair(t, network)
			client := NewBus(a, test.clientOpts)
			server := NewBus(b, test.serverOpts)

			done := make(chan error, 1)
			go func() { done <- server.establishEncryption(true) }()
			err := client.establishEncryption(false)
			if test.handshakeFailure {
				require.ErrorContains(t, err, "encryption")
				require.ErrorContains(t, <-done, "encryption")
				return
			}
			require.NoError(t, err)
			require.NoError(t, <-done)

			for _, bus := range []*Bus{client, server} {
				conn, ok := bus.conn.(*tls.Conn)
				require.Equal(t, test.encryptedConn, ok)
				if ok {
					require.True(t, conn.ConnectionState().HandshakeComplete)
				}
			}

			message := [][]byte{
				[]byte("ping"),
				[]byte("pong"),
				[]byte(""),
				nil,
			}

			transfer := func(sender, receiver *Bus) {
				t.Helper()
				require.NoError(t, sender.Send(guid.New(), message, &busSendOptions{}))
				transferred, err := receiver.Receive()
				require.NoError(t, err)
				require.Equal(t, packetMessage, transferred.fixHeader.typ)
				require.Equal(t, message, transferred.parts)
				requirePacketChecksums(t, transferred, network)
			}
			transfer(client, server)
			transfer(server, client)
		})
	}
}
