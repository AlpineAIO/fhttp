package http2

import (
	"context"
	"fmt"
	"strings"

	http "github.com/AlpineAIO/fhttp"
	"github.com/AlpineAIO/fhttp/http2/hpack"
	"golang.org/x/net/http/httpguts"
)

// Verbatim makes the Transport send a request exactly as another client
// wrote it, for a proxy relaying that client's requests on its own
// connection. Attach it to the request with WithVerbatim.
//
// The HEADERS block is Fields as given: nothing is added, dropped,
// reordered or re-cased, and Request.Header is ignored. Request.URL still
// picks the connection, and Request.Body and ContentLength still give the
// body. The response body comes back as the server sent it (never
// decompressed).
type Verbatim struct {
	// Fields is the whole header block, pseudo-headers first.
	Fields []hpack.HeaderField

	// Stream, if set, is called when the request gets its stream on cc,
	// just before its HEADERS frame is written, and returns that frame's
	// priority. It runs with cc locked, so it must not block or call cc.
	// A retried request calls it again.
	Stream func(cc *ClientConn, streamID uint32) PriorityParam

	// ResponseFields is set to the response's header block, in wire
	// order, before RoundTrip returns it.
	ResponseFields []hpack.HeaderField
}

type verbatimKey struct{}

// WithVerbatim returns a copy of ctx carrying v.
func WithVerbatim(ctx context.Context, v *Verbatim) context.Context {
	return context.WithValue(ctx, verbatimKey{}, v)
}

func verbatimOf(req *http.Request) *Verbatim {
	if req == nil {
		return nil
	}
	v, _ := req.Context().Value(verbatimKey{}).(*Verbatim)
	return v
}

// requires cc.mu be held.
func (cc *ClientConn) encodeVerbatim(fields []hpack.HeaderField) ([]byte, error) {
	var size uint64
	for _, f := range fields {
		name := strings.TrimPrefix(f.Name, ":")
		if !validWireHeaderFieldName(name) {
			return nil, fmt.Errorf("http2: invalid header field name %q", f.Name)
		}
		if !httpguts.ValidHeaderFieldValue(f.Value) {
			return nil, fmt.Errorf("http2: invalid header field value for %q", f.Name)
		}
		size += uint64(f.Size())
	}
	if size > cc.peerMaxHeaderListSize {
		return nil, errRequestHeaderListSize
	}
	cc.hbuf.Reset()
	for _, f := range fields {
		cc.henc.WriteField(f)
	}
	return cc.hbuf.Bytes(), nil
}

// WritePriority sends a PRIORITY frame for one of cc's streams, as a
// client does when it changes a request's priority.
func (cc *ClientConn) WritePriority(streamID uint32, p PriorityParam) error {
	cc.wmu.Lock()
	defer cc.wmu.Unlock()
	if cc.werr != nil {
		return cc.werr
	}
	if err := cc.fr.WritePriority(streamID, p); err != nil {
		return err
	}
	return cc.bw.Flush()
}
