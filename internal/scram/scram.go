// Package scram implements a SCRAM-{SHA-1,etc} client per RFC5802.
//
// https://www.rfc-editor.org/rfc/rfc5802.html
package scram

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"hash"
	"strconv"
	"strings"
)

// Client implements a SCRAM-* client (SCRAM-SHA-1, SCRAM-SHA-256, etc).
//
// A Client may be used within a SASL conversation with logic resembling:
//
//	var in []byte
//	var client = scram.NewClient(sha1.New, user, pass)
//	for client.Step(in) {
//	        out := client.Out()
//	        // send out to server
//	        in := serverOut
//	}
//	if client.Err() != nil {
//	        // auth failed
//	}
type Client struct {
	newHash func() hash.Hash
	user    string
	pass    string
	minIter uint
	maxIter uint
	step    int
	out     bytes.Buffer
	err     error

	clientNonce       []byte
	serverNonce       []byte
	saltedPass        []byte
	authMsg           bytes.Buffer
	channelBinding    bool
	tlsServerEndPoint []byte
}

// NewClient returns a new SCRAM-* client with the provided hash algorithm.
//
// For SCRAM-SHA-256, for example, use:
//
//	client := scram.NewClient(sha256.New, user, pass)
func NewClient(newHash func() hash.Hash, user, pass string) *Client {
	c := &Client{newHash: newHash, user: user, pass: pass, minIter: 1000, maxIter: 10_000_000}
	c.out.Grow(256)
	c.authMsg.Grow(256)
	return c
}

// Set client nonce for tests.
func (c *Client) setNonce(nonce []byte) { c.clientNonce = nonce }

// ChannelBinding enables the use of TLS channel binding.
//
// enabled indicates if the client wants channel binding. This should usually be
// true, unless explicitly disabled by a user option or the like.
//
// Endpoint should be a hash of the server's certificate, as per the
// 'tls-server-end-point' channel binding type. This allows the server to verify
// the SCRAM authentication matches the TLS certificate.
//
// Ref:
//
// https://www.rfc-editor.org/rfc/rfc5802.html#section-6 (the 'tls-unique'
// described there is considered insecure/deprecated, PostgreSQL only implements
// 'tls-server-end-point').
//
// https://www.rfc-editor.org/rfc/rfc5929.html#section-4
func (c *Client) ChannelBinding(enabled bool, endpoint []byte) {
	c.channelBinding, c.tlsServerEndPoint = enabled, endpoint
}

// AcceptIterations sets the minimum number of iterations that we accept.
//
// The default is 1000 and 10_000_000.
func (c *Client) AcceptIterations(minIter, maxIter uint) {
	c.minIter, c.maxIter = minIter, maxIter
}

// Out returns the data to be sent to the server in the current step.
func (c *Client) Out() []byte {
	if c.out.Len() == 0 {
		return nil
	}
	return c.out.Bytes()
}

// Err returns the error that occurred, or nil if there were no errors.
func (c *Client) Err() error { return c.err }

var escaper = strings.NewReplacer("=", "=3D", ",", "=2C")

// Step processes the incoming data from the server and makes the
// next round of data for the server available via Client.Out.
// Step returns false if there are no errors and more data is
// still expected.
func (c *Client) Step(in []byte) bool {
	c.out.Reset()
	if c.step > 2 || c.err != nil {
		return false
	}
	c.step++
	switch c.step {
	case 1:
		c.err = c.stepClientFirst(in)
	case 2:
		c.err = c.stepServerFirst(in)
	case 3:
		c.err = c.stepServerFinal(in)
	}
	return c.step > 2 || c.err != nil
}

func (c *Client) stepClientFirst(in []byte) error {
	if len(c.clientNonce) == 0 {
		const nonceLen = 16
		buf := make([]byte, nonceLen+base64.StdEncoding.EncodedLen(nonceLen))
		rand.Read(buf[:nonceLen]) // Never returns error.
		c.clientNonce = buf[nonceLen:]
		base64.StdEncoding.Encode(c.clientNonce, buf[:nonceLen])
	}
	c.authMsg.WriteString("n=")
	escaper.WriteString(&c.authMsg, stringprep(c.user))
	c.authMsg.WriteString(",r=")
	c.authMsg.Write(c.clientNonce)
	switch {
	case c.channelBinding && len(c.tlsServerEndPoint) > 0: // Server and client both support channel binding
		c.out.WriteString("p=tls-server-end-point,,")
	case len(c.tlsServerEndPoint) > 0: // Client supports channel binding, but server doesn't
		c.out.WriteString("y,,")
	default:
		c.out.WriteString("n,,")
	}

	c.out.Write(c.authMsg.Bytes())
	return nil
}

// Also writes client-final message
func (c *Client) stepServerFirst(in []byte) error {
	c.authMsg.WriteByte(',')
	c.authMsg.Write(in)

	fields := bytes.Split(in, []byte(","))
	if len(fields) != 3 {
		return fmt.Errorf("expected 3 fields in first SCRAM-SHA-256 server message, got %d: %q", len(fields), in)
	}
	if !bytes.HasPrefix(fields[0], []byte("r=")) || len(fields[0]) < 2 {
		return fmt.Errorf("server sent an invalid SCRAM-SHA-256 nonce: %q", fields[0])
	}
	if !bytes.HasPrefix(fields[1], []byte("s=")) || len(fields[1]) < 6 {
		return fmt.Errorf("server sent an invalid SCRAM-SHA-256 salt: %q", fields[1])
	}
	if !bytes.HasPrefix(fields[2], []byte("i=")) || len(fields[2]) < 3 {
		return fmt.Errorf("server sent an invalid SCRAM-SHA-256 iteration count: %q", fields[2])
	}

	c.serverNonce = fields[0][2:]
	if !bytes.HasPrefix(c.serverNonce, c.clientNonce) {
		return fmt.Errorf("server SCRAM-SHA-256 nonce is not prefixed by client nonce; have: %q", c.serverNonce)
	}

	salt := make([]byte, base64.StdEncoding.DecodedLen(len(fields[1][2:])))
	n, err := base64.StdEncoding.Decode(salt, fields[1][2:])
	if err != nil {
		return fmt.Errorf("decoding SCRAM-SHA-256 salt sent by server: %q: %w", fields[1], err)
	}
	salt = salt[:n]
	iterCount, err := strconv.ParseUint(string(fields[2][2:]), 10, 0)
	if err != nil || iterCount <= 0 {
		return fmt.Errorf("server sent an invalid SCRAM-SHA-256 iteration count: %q", fields[2])
	}
	if uint(iterCount) < c.minIter {
		return fmt.Errorf("server iteration count %d lower than minimum of %d ", iterCount, c.minIter)
	}
	if uint(iterCount) > c.maxIter {
		return fmt.Errorf("server iteration count %d higher than maximum of %d ", iterCount, c.maxIter)
	}
	c.saltPassword(salt, uint(iterCount))

	// Write client-final message
	c.authMsg.WriteString(",c=")
	mode := "biws" // No channel binding
	if c.channelBinding && len(c.tlsServerEndPoint) > 0 {
		mode = base64.StdEncoding.EncodeToString(append([]byte("p=tls-server-end-point,,"), c.tlsServerEndPoint...))
	} else if len(c.tlsServerEndPoint) > 0 { // Client supports channel binding but server doesn't.
		mode = "eSws"
	}
	c.authMsg.WriteString(mode)
	c.authMsg.WriteString(",r=")
	c.authMsg.Write(c.serverNonce)

	c.out.WriteString("c=")
	c.out.WriteString(mode)
	c.out.WriteString(",r=")
	c.out.Write(c.serverNonce)
	c.out.WriteString(",p=")
	c.out.Write(c.clientProof())
	return nil
}

func (c *Client) stepServerFinal(in []byte) error {
	var isv, ise bool
	var fields = bytes.Split(in, []byte(","))
	if len(fields) == 1 {
		isv = bytes.HasPrefix(fields[0], []byte("v="))
		ise = bytes.HasPrefix(fields[0], []byte("e="))
	}
	if ise {
		return fmt.Errorf("SCRAM-SHA-256 authentication error: %s", fields[0][2:])
	} else if !isv {
		return fmt.Errorf("unsupported SCRAM-SHA-256 final message from server: %q", in)
	}
	if !bytes.Equal(c.serverSignature(), fields[0][2:]) {
		return fmt.Errorf("cannot authenticate SCRAM-SHA-256 server signature: %q", fields[0][2:])
	}
	return nil
}

func (c *Client) saltPassword(salt []byte, iterCount uint) {
	mac := hmac.New(c.newHash, []byte(c.pass))
	mac.Write(salt)
	mac.Write([]byte{0, 0, 0, 1})
	ui := mac.Sum(nil)
	hi := make([]byte, len(ui))
	copy(hi, ui)
	for i := uint(1); i < iterCount; i++ {
		mac.Reset()
		mac.Write(ui)
		mac.Sum(ui[:0])
		for j, b := range ui {
			hi[j] ^= b
		}
	}
	c.saltedPass = stringprep(hi)
}

func (c *Client) clientProof() []byte {
	mac := hmac.New(c.newHash, c.saltedPass)
	mac.Write([]byte("Client Key"))
	clientKey := mac.Sum(nil)
	hash := c.newHash()
	hash.Write(clientKey)
	storedKey := hash.Sum(nil)
	mac = hmac.New(c.newHash, storedKey)
	mac.Write(c.authMsg.Bytes())
	clientProof := mac.Sum(nil)
	for i, b := range clientKey {
		clientProof[i] ^= b
	}
	clientProof64 := make([]byte, base64.StdEncoding.EncodedLen(len(clientProof)))
	base64.StdEncoding.Encode(clientProof64, clientProof)
	return clientProof64
}

func (c *Client) serverSignature() []byte {
	mac := hmac.New(c.newHash, c.saltedPass)
	mac.Write([]byte("Server Key"))
	serverKey := mac.Sum(nil)

	mac = hmac.New(c.newHash, serverKey)
	mac.Write(c.authMsg.Bytes())
	serverSignature := mac.Sum(nil)

	encoded := make([]byte, base64.StdEncoding.EncodedLen(len(serverSignature)))
	base64.StdEncoding.Encode(encoded, serverSignature)
	return encoded
}

// TODO: stringprep should implement the "SASLprep" profile (RFC4013) of the
// "stringprep" algorithm (RFC3454) treating it as a query string (i.e.,
// unassigned Unicode code points are allowed).
//
// This is currently not implemented, as it requires Unicode normalisation and I
// don't want to add a dependency on x/text. So either need to re-implement it,
// or wait until it's added to stdlib (maybe). https://go.dev/issue/83838
//
// It's a "SHOULD", so not mandatory. But we should do it at some point.
//
// https://www.rfc-editor.org/rfc/rfc3454.html
// https://www.rfc-editor.org/rfc/rfc4013.html
func stringprep[T string | []byte](s T) T {
	return s
}
