package bus

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/go/crc64"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/core/bus"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
)

type AttributeKey string

const (
	AttributeKeyFeatureID   AttributeKey = "feature_id"
	AttributeKeyFeatureName AttributeKey = "feature_name"
)

type EncryptionMode int

const (
	// TODO(khlebnikov) Add enum into proto file.
	EncryptionModeDisabled EncryptionMode = 0
	EncryptionModeOptional EncryptionMode = 1
	EncryptionModeRequired EncryptionMode = 2
)

type Options struct {
	Address string
	Network string
	Logger  log.Logger

	EncryptionMode EncryptionMode
	TLSConfig      *tls.Config
}

// NOTE: See yt/yt/core/bus/tcp/packet.cpp

type packetType uint16
type packetFlags uint16

const (
	packetMessage = packetType(0)
	packetAck     = packetType(1)
	packetSSLAck  = packetType(2)

	packetFlagsNone                   = packetFlags(0x0000)
	packetFlagsRequestAcknowledgement = packetFlags(0x0001)

	packetSignature    = uint32(0x78616d4f)
	handshakeSignature = uint32(0x68737562)
	nullPartSize       = uint32(0xffffffff)
	maxPartSize        = 512 * 1024 * 1024

	// The C++ bus uses zero for each omitted checksum, including on TCP.
	nullChecksum = uint64(0)

	// Similar to MaxMessagePartCount in yt/yt/core/bus/public.h.
	maxPartCount  = 1 << 28
	fixHeaderSize = 36

	// Similar to MaxBatchWriteSize in yt/yt/core/bus/tcp/connection.cpp.
	writeChunkSize = 64 * 1024
)

type fixedHeader struct {
	signature uint32
	typ       packetType
	flags     packetFlags
	packetID  guid.GUID
	partCount uint32
	checksum  uint64
}

func (p *fixedHeader) isVariablePacket() bool {
	// NOTE: Message packets always have variable header, other only when have payload.
	return p.typ == packetMessage || p.partCount > 0
}

func (p *fixedHeader) data(computeCRC bool) []byte {
	res := make([]byte, fixHeaderSize)
	binary.LittleEndian.PutUint32(res[0:4], p.signature)
	binary.LittleEndian.PutUint16(res[4:6], uint16(p.typ))
	binary.LittleEndian.PutUint16(res[6:8], uint16(p.flags))

	a, b, c, d := p.packetID.Parts()
	binary.LittleEndian.PutUint32(res[8:12], a)
	binary.LittleEndian.PutUint32(res[12:16], b)
	binary.LittleEndian.PutUint32(res[16:20], c)
	binary.LittleEndian.PutUint32(res[20:24], d)

	binary.LittleEndian.PutUint32(res[24:28], p.partCount)

	if computeCRC {
		binary.LittleEndian.PutUint64(res[28:36], crc64.Checksum(res[0:28]))
	}

	return res
}

type variableHeader struct {
	sizes          []uint32
	checksums      []uint64
	headerChecksum uint64
}

func (p *variableHeader) dataSize() int {
	return (8+4)*len(p.sizes) + 8
}

func (p *variableHeader) data(computeCRC bool) []byte {
	res := make([]byte, p.dataSize())
	c := 0
	for _, p := range p.sizes {
		binary.LittleEndian.PutUint32(res[c:c+4], p)
		c = c + 4
	}

	for _, p := range p.checksums {
		binary.LittleEndian.PutUint64(res[c:c+8], p)
		c = c + 8
	}

	if computeCRC {
		binary.LittleEndian.PutUint64(res[c:c+8], crc64.Checksum(res[:c]))
	}
	return res
}

type busMsg struct {
	fixHeader fixedHeader
	varHeader variableHeader
	parts     [][]byte
}

func newVariableHeader(data [][]byte, computeCRC bool) variableHeader {
	varHdr := variableHeader{
		checksums: make([]uint64, len(data)),
		sizes:     make([]uint32, len(data)),
	}

	for i, p := range data {
		if p == nil {
			varHdr.sizes[i] = nullPartSize
		} else {
			varHdr.sizes[i] = uint32(len(p))
		}

		if computeCRC {
			varHdr.checksums[i] = crc64.Checksum(p)
		}
	}

	return varHdr
}

func (c *Bus) writePacket(w io.Writer, id guid.GUID, typ packetType, flags packetFlags, parts [][]byte) (int, error) {
	hdr := fixedHeader{
		typ:       typ,
		flags:     flags,
		partCount: uint32(len(parts)),
		packetID:  id,
		signature: packetSignature,
	}
	varHdr := newVariableHeader(parts, c.generateChecksums)
	n, err := w.Write(hdr.data(c.generateChecksums))
	if err != nil || !hdr.isVariablePacket() {
		return n, err
	}

	l, err := w.Write(varHdr.data(c.generateChecksums))
	n += l
	if err != nil {
		return n, err
	}

	for _, part := range parts {
		l, err := w.Write(part)
		n += l
		if err != nil {
			return n, err
		}
	}

	return n, nil
}

type Bus struct {
	id      guid.GUID
	options Options
	conn    net.Conn
	logger  log.Logger
	once    sync.Once
	closed  atomic.Bool

	// connMu guards replacing conn with a TLS connection against a
	// concurrent Close. Other accesses are not concurrent with the replacement.
	connMu sync.Mutex

	// isServer marks the bus of an accepted connection; a peer disconnect
	// is a normal event there and is not logged as an error.
	isServer bool

	generateChecksums bool
	writeStallTimeout time.Duration
}

func NewBus(conn net.Conn, options Options) *Bus {
	// Like the C++ bus, omit checksums on Unix sockets, starting with the
	// handshake. Accepted connections may have no network in options.
	addr := conn.LocalAddr()
	bus := &Bus{
		id:                guid.New(),
		options:           options,
		conn:              conn,
		generateChecksums: addr == nil || addr.Network() != "unix",
	}

	logger := options.Logger
	if logger == nil {
		logger = &nop.Logger{}
	}
	bus.setLogger(logger)

	return bus
}

func (c *Bus) setLogger(l log.Logger) {
	c.logger = log.With(l, log.Any("busID", c.id))
}

func (c *Bus) Close() {
	c.once.Do(func() {
		c.closed.Store(true)

		c.connMu.Lock()
		conn := c.conn
		c.connMu.Unlock()

		if err := conn.Close(); err != nil {
			c.logError("Connection close error", err)
		}

		c.logger.Trace("Bus closed")
	})
}

type DeliveryTrackingLevel int

const (
	DeliveryTrackingLevelNone      DeliveryTrackingLevel = 0
	DeliveryTrackingLevelErrorOnly DeliveryTrackingLevel = 1
	DeliveryTrackingLevelFull      DeliveryTrackingLevel = 2
)

type busSendOptions struct {
	DeliveryTrackingLevel DeliveryTrackingLevel
}

func (c *Bus) Send(packetID guid.GUID, packetData [][]byte, opts *busSendOptions) error {
	flags := packetFlagsNone
	if opts.DeliveryTrackingLevel == DeliveryTrackingLevelFull {
		flags = packetFlagsRequestAcknowledgement
	}

	l, err := c.writePacket(c.writer(), packetID, packetMessage, flags, packetData)
	if err != nil {
		c.logError("Unable to send packet", err)
		return err
	}

	c.logger.Trace("Packet sent",
		log.String("id", packetID.String()),
		log.Any("bytes", l))

	return nil
}

func (c *Bus) sendAck(packetID guid.GUID) error {
	l, err := c.writePacket(c.writer(), packetID, packetAck, packetFlagsNone, nil)
	if err != nil {
		c.logError("Unable to send ack", err)
		return err
	}

	c.logger.Trace("Ack sent",
		log.String("id", packetID.String()),
		log.Any("bytes", l))

	return nil
}

func (c *Bus) writer() io.Writer {
	if c.writeStallTimeout <= 0 {
		return c.conn
	}
	return &stallWriter{conn: c.conn, timeout: c.writeStallTimeout}
}

// stallWriter fails a write that makes no progress for the timeout, similar to
// write_stall_timeout of the C++ bus. The deadline is extended before each
// chunk, because a TLS connection cannot be written to after a write times out.
//
// NOTE: The deadline is left set after the write. Clearing it could race with
// tls.Conn.Close, which sets its own deadline for sending close_notify.
type stallWriter struct {
	conn    net.Conn
	timeout time.Duration
}

func (w *stallWriter) Write(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		if err := w.conn.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil {
			return n, err
		}

		m, err := w.conn.Write(p[n:min(n+writeChunkSize, len(p))])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// logError logs an I/O error. An error caused by Close and, on a server, a peer
// disconnect or a stalled write are not logged as errors.
func (c *Bus) logError(msg string, err error) {
	switch {
	case c.closed.Load() && errors.Is(err, net.ErrClosed):
		c.logger.Trace(msg, log.Error(err))
	case c.isServer && (isPeerDisconnect(err) || errors.Is(err, os.ErrDeadlineExceeded)):
		c.logger.Debug(msg, log.Error(err))
	default:
		c.logger.Error(msg, log.Error(err))
	}
}

// isPeerDisconnect reports whether err means that the peer has closed or reset
// the connection or has become unreachable.
func isPeerDisconnect(err error) bool {
	return errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH)
}

func (c *Bus) Receive() (busMsg, error) {
	packet, err := c.receive()
	if err != nil {
		switch {
		case c.closed.Load() && errors.Is(err, net.ErrClosed):
			c.logger.Trace("Unable to receive from closed connection", log.Error(err))
		case c.isServer && isPeerDisconnect(err):
			c.logger.Debug("Connection closed by peer", log.Error(err))
		default:
			c.logger.Error("Receive error", log.Error(err))
		}
		return busMsg{}, err
	}

	c.logger.Trace("Packet received",
		log.String("id", packet.fixHeader.packetID.String()),
		log.Any("type", packet.fixHeader.typ),
		log.Int16("flags", int16(packet.fixHeader.flags)))

	return packet, nil
}

func (c *Bus) receive() (busMsg, error) {
	rawFixHeader := make([]byte, fixHeaderSize)
	if _, err := io.ReadFull(c.conn, rawFixHeader); err != nil {
		return busMsg{}, fmt.Errorf("bus: error reading fix header: %w", err)
	}

	fixHeader := fixedHeader{}
	fixHeader.signature = binary.LittleEndian.Uint32(rawFixHeader[0:4])
	if fixHeader.signature != packetSignature {
		return busMsg{}, errors.New("bus: signature mismatch")
	}

	fixHeader.typ = packetType(binary.LittleEndian.Uint16(rawFixHeader[4:6]))
	fixHeader.flags = packetFlags(binary.LittleEndian.Uint16(rawFixHeader[6:8]))
	fixHeader.packetID = guid.FromParts(
		binary.LittleEndian.Uint32(rawFixHeader[8:12]),
		binary.LittleEndian.Uint32(rawFixHeader[12:16]),
		binary.LittleEndian.Uint32(rawFixHeader[16:20]),
		binary.LittleEndian.Uint32(rawFixHeader[20:24]),
	)
	fixHeader.partCount = binary.LittleEndian.Uint32(rawFixHeader[24:28])
	fixHeader.checksum = binary.LittleEndian.Uint64(rawFixHeader[28:])

	if expected := fixHeader.checksum; expected != nullChecksum && expected != crc64.Checksum(rawFixHeader[:28]) {
		return busMsg{}, fmt.Errorf("bus: fixed header checksum mismatch")
	}

	if fixHeader.partCount > maxPartCount {
		return busMsg{}, fmt.Errorf("bus: too many parts: %d > %d", fixHeader.partCount, maxPartCount)
	}

	if !fixHeader.isVariablePacket() {
		return busMsg{
			parts:     nil,
			fixHeader: fixHeader,
			varHeader: variableHeader{},
		}, nil
	}

	// variableHeader
	varHeader := variableHeader{
		sizes:     make([]uint32, fixHeader.partCount),
		checksums: make([]uint64, fixHeader.partCount),
	}

	rawVarHeader := make([]byte, int((4+8)*fixHeader.partCount+8))
	if _, err := io.ReadFull(c.conn, rawVarHeader); err != nil {
		return busMsg{}, fmt.Errorf("bus: error reading var header: %w", err)
	}

	p := 0
	for i := range varHeader.sizes {
		varHeader.sizes[i] = binary.LittleEndian.Uint32(rawVarHeader[p : p+4])
		p = p + 4
	}
	for i := range varHeader.checksums {
		varHeader.checksums[i] = binary.LittleEndian.Uint64(rawVarHeader[p : p+8])
		p = p + 8
	}
	varHeader.headerChecksum = binary.LittleEndian.Uint64(rawVarHeader[p:])

	if expected := varHeader.headerChecksum; expected != nullChecksum {
		if actual := crc64.Checksum(rawVarHeader[:p]); actual != expected {
			return busMsg{}, fmt.Errorf("bus: variable header checksum mismatch, expected %x got %x", expected, actual)
		}
	}

	parts := make([][]byte, fixHeader.partCount)
	for i, partSize := range varHeader.sizes {
		var part []byte
		if partSize != nullPartSize {
			if partSize > maxPartSize {
				return busMsg{}, fmt.Errorf("bus: part is too big, max %v, actual %v", maxPartSize, partSize)
			}

			part = make([]byte, partSize)
			if _, err := io.ReadFull(c.conn, part); err != nil {
				return busMsg{}, fmt.Errorf("bus: error reading part %d: %w", i, err)
			}
			parts[i] = part
		}

		if expected := varHeader.checksums[i]; expected != nullChecksum && expected != crc64.Checksum(part) {
			return busMsg{}, fmt.Errorf("bus: part checksum mismatch")
		}
	}

	return busMsg{
		parts:     parts,
		fixHeader: fixHeader,
		varHeader: varHeader,
	}, nil
}

func (c *Bus) sendHandshake() error {
	handshake := bus.THandshake{
		ConnectionId:   misc.NewProtoFromGUID(c.id),
		EncryptionMode: ptr.Int32(int32(c.options.EncryptionMode)),
	}

	handshakeData, err := proto.Marshal(&handshake)
	if err != nil {
		return fmt.Errorf("bus: error marshal handshake: %w", err)
	}

	data := make([]byte, proto.Size(&handshake)+4)
	binary.LittleEndian.PutUint32(data[0:4], handshakeSignature)
	copy(data[4:], handshakeData)

	handshakePacketID := guid.FromParts(1, 0, 0, 0)
	l, err := c.writePacket(c.conn, handshakePacketID, packetMessage, packetFlagsNone, [][]byte{data})
	if err != nil {
		return fmt.Errorf("bus: error sending handshake: %w", err)
	}

	c.logger.Trace("Handshake sent",
		log.Any("bytes", l))

	return nil
}

func (c *Bus) exchangeHandshake(isServer bool) (bool, error) {
	// A C++ client that receives our handshake before sending its own can
	// miss the SSL ACK. Let the client initiate the exchange in all modes.
	if !isServer {
		if err := c.sendHandshake(); err != nil {
			return false, err
		}
	}

	msg, err := c.receive()
	if err != nil {
		return false, fmt.Errorf("bus: error receiving handshake: %w", err)
	}

	if msg.fixHeader.typ != packetMessage {
		return false, fmt.Errorf("bus: handshake type mismatch")
	}

	if msg.fixHeader.partCount != 1 {
		return false, fmt.Errorf("bus: handshake part count mismatch")
	}

	if msg.fixHeader.packetID != guid.FromParts(1, 0, 0, 0) {
		return false, fmt.Errorf("bus: handshake packet id mismatch")
	}

	data := msg.parts[0]
	if len(data) < 4 {
		return false, fmt.Errorf("bus: handshake data too small")
	}

	signature := binary.LittleEndian.Uint32(data[0:4])
	if signature != handshakeSignature {
		return false, fmt.Errorf("bus: handshake data signature mismatch")
	}

	var handshake bus.THandshake
	if err := proto.Unmarshal(data[4:], &handshake); err != nil {
		return false, fmt.Errorf("bus: handshake data unmarshal error: %w", err)
	}

	em := EncryptionMode(handshake.GetEncryptionMode())
	c.logger.Trace("Handshake received", log.Int("encryption_mode", int(em)))

	// Reply even on a mode mismatch so the client can report it too.
	if isServer {
		if err := c.sendHandshake(); err != nil {
			return false, err
		}
	}

	if em == EncryptionModeRequired || c.options.EncryptionMode == EncryptionModeRequired {
		if em == EncryptionModeDisabled {
			return false, fmt.Errorf("bus: peer rejects encryption")
		}
		if c.options.EncryptionMode == EncryptionModeDisabled {
			return false, fmt.Errorf("bus: peer requires encryption")
		}
		return true, nil
	}

	return false, nil
}

func (c *Bus) sendSSLAck() error {
	l, err := c.writePacket(c.conn, guid.FromParts(2, 0, 0, 0), packetSSLAck, packetFlagsNone, nil)
	if err != nil {
		return fmt.Errorf("bus: error sending SSL ACK: %w", err)
	}

	c.logger.Trace("SSL ACK sent",
		log.Any("bytes", l))

	return nil
}

func (c *Bus) receiveSSLAck() error {
	msg, err := c.receive()
	if err != nil {
		return fmt.Errorf("bus: error receiving SSL ACK: %w", err)
	}

	if msg.fixHeader.typ != packetSSLAck {
		return fmt.Errorf("bus: SSL ACK type mismatch")
	}

	if msg.fixHeader.partCount != 0 {
		return fmt.Errorf("bus: SSL ACK part count mismatch")
	}

	if msg.fixHeader.packetID != guid.FromParts(2, 0, 0, 0) {
		return fmt.Errorf("bus: SSL ACK packet id mismatch")
	}

	c.logger.Trace("SSL ACK received")

	return nil
}

func (c *Bus) establishEncryption(isServer bool) error {
	if encrypt, err := c.exchangeHandshake(isServer); err != nil {
		return err
	} else if !encrypt {
		return nil
	}

	// The C++ client expects a separate SSL ACK in response to its own.
	// Sending it with the handshake can stall the first encrypted read.
	first, second := c.sendSSLAck, c.receiveSSLAck
	if isServer {
		first, second = second, first
	}
	if err := first(); err != nil {
		return err
	}
	if err := second(); err != nil {
		return err
	}

	// NOTE: tls.Server panics on a nil config.
	if c.options.TLSConfig == nil {
		return errors.New("bus: TLS config is not set")
	}

	var conn *tls.Conn
	if isServer {
		conn = tls.Server(c.conn, c.options.TLSConfig)
	} else {
		conn = tls.Client(c.conn, c.options.TLSConfig)
	}
	if err := conn.Handshake(); err != nil {
		return fmt.Errorf("bus: error performing SSL handshake: %w", err)
	}

	c.connMu.Lock()
	c.conn = conn
	c.connMu.Unlock()

	return nil
}

func Dial(ctx context.Context, options Options) (*Bus, error) {
	network := options.Network
	if network == "" {
		network = "tcp"
	}

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, network, options.Address)
	if err != nil {
		return nil, err
	}

	bus := NewBus(conn, options)
	if err := bus.establishEncryption(false); err != nil {
		bus.Close()
		return nil, err
	}

	return bus, nil
}
