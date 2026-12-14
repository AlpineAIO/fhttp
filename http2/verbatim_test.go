package http2

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

	http "github.com/AlpineAIO/fhttp"
	"github.com/AlpineAIO/fhttp/http2/hpack"
)

// readMetaHeaders reads frames until a HEADERS block, skipping
// connection housekeeping.
func (ct *clientTester) readMetaHeaders() (*MetaHeadersFrame, error) {
	for {
		f, err := ct.readFrame()
		if err != nil {
			return nil, err
		}
		switch f := f.(type) {
		case *MetaHeadersFrame:
			return f, nil
		case *SettingsFrame, *WindowUpdateFrame:
			continue
		default:
			return nil, fmt.Errorf("got %T, want HEADERS", f)
		}
	}
}

func TestTransportVerbatimRequest(t *testing.T) {
	fields := []hpack.HeaderField{
		{Name: ":method", Value: "GET"},
		{Name: ":authority", Value: "dummy.tld"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/a|b?x=%7C1"},
		{Name: "sec-ch-ua-platform", Value: `"Windows"`},
		{Name: "user-agent", Value: "UA/1"},
		{Name: "cookie", Value: "a=1"},
		{Name: "cookie", Value: "b=2"},
		{Name: "accept-encoding", Value: "gzip, deflate, br, zstd"},
		{Name: "priority", Value: "u=1, i"},
	}
	prio := PriorityParam{StreamDep: 0, Exclusive: true, Weight: 219}
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	io.WriteString(zw, "compressed body")
	zw.Close()
	resFields := []hpack.HeaderField{
		{Name: ":status", Value: "200"},
		{Name: "content-type", Value: "text/plain"},
		{Name: "x-z", Value: "1"},
		{Name: "content-encoding", Value: "gzip"},
		{Name: "x-a", Value: "2"},
	}

	ct := newClientTester(t)
	clientDone := make(chan struct{})
	ct.client = func() error {
		defer close(clientDone)
		var calls int
		v := &Verbatim{Fields: fields, Stream: func(cc *ClientConn, id uint32) PriorityParam {
			calls++
			if cc == nil || id != 1 {
				t.Errorf("Stream(%p, %d), want a conn and stream 1", cc, id)
			}
			return prio
		}}
		req, _ := http.NewRequest("GET", "https://dummy.tld/ignored", nil)
		req.Header.Set("X-Ignored", "1")
		req = req.WithContext(WithVerbatim(req.Context(), v))
		res, err := ct.tr.RoundTrip(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil {
			return err
		}
		if !bytes.Equal(body, gz.Bytes()) {
			return fmt.Errorf("body = %q, want the raw gzip bytes", body)
		}
		if calls != 1 {
			return fmt.Errorf("Stream called %d times, want 1", calls)
		}
		if !reflect.DeepEqual(v.ResponseFields, resFields) {
			return fmt.Errorf("ResponseFields = %v, want %v", v.ResponseFields, resFields)
		}
		return nil
	}
	ct.server = func() error {
		ct.fr.ReadMetaHeaders = hpack.NewDecoder(initialHeaderTableSize, nil)
		ct.greet()
		mh, err := ct.readMetaHeaders()
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(mh.Fields, fields) {
			return fmt.Errorf("fields = %v, want %v", mh.Fields, fields)
		}
		if !mh.HasPriority() || mh.Priority != prio {
			return fmt.Errorf("priority = %v (set %v), want %v", mh.Priority, mh.HasPriority(), prio)
		}
		if !mh.StreamEnded() {
			return fmt.Errorf("GET HEADERS without END_STREAM")
		}
		var buf bytes.Buffer
		enc := hpack.NewEncoder(&buf)
		for _, f := range resFields {
			enc.WriteField(f)
		}
		ct.fr.WriteHeaders(HeadersFrameParam{StreamID: mh.StreamID, EndHeaders: true, BlockFragment: buf.Bytes()})
		ct.fr.WriteData(mh.StreamID, true, gz.Bytes())
		<-clientDone
		return nil
	}
	ct.run()
}

func TestTransportVerbatimBody(t *testing.T) {
	fields := []hpack.HeaderField{
		{Name: ":method", Value: "POST"},
		{Name: ":authority", Value: "dummy.tld"},
		{Name: ":scheme", Value: "https"},
		{Name: ":path", Value: "/checkpoint"},
		{Name: "content-length", Value: "5"},
		{Name: "content-type", Value: "application/x-www-form-urlencoded"},
	}
	ct := newClientTester(t)
	clientDone := make(chan struct{})
	ct.client = func() error {
		defer close(clientDone)
		req, _ := http.NewRequest("POST", "https://dummy.tld/checkpoint", strings.NewReader("a=b&c"))
		req = req.WithContext(WithVerbatim(req.Context(), &Verbatim{Fields: fields}))
		res, err := ct.tr.RoundTrip(req)
		if err != nil {
			return err
		}
		res.Body.Close()
		if res.StatusCode != 204 {
			return fmt.Errorf("status = %d", res.StatusCode)
		}
		return nil
	}
	ct.server = func() error {
		ct.fr.ReadMetaHeaders = hpack.NewDecoder(initialHeaderTableSize, nil)
		ct.greet()
		mh, err := ct.readMetaHeaders()
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(mh.Fields, fields) {
			return fmt.Errorf("fields = %v, want %v (nothing added)", mh.Fields, fields)
		}
		if mh.StreamEnded() {
			return fmt.Errorf("POST HEADERS ended the stream")
		}
		f, err := ct.readNonSettingsFrame()
		if err != nil {
			return err
		}
		df, ok := f.(*DataFrame)
		if !ok || string(df.Data()) != "a=b&c" || !df.StreamEnded() {
			return fmt.Errorf("got %v, want one DATA frame with the body and END_STREAM", f)
		}
		var buf bytes.Buffer
		hpack.NewEncoder(&buf).WriteField(hpack.HeaderField{Name: ":status", Value: "204"})
		ct.fr.WriteHeaders(HeadersFrameParam{StreamID: mh.StreamID, EndHeaders: true, EndStream: true, BlockFragment: buf.Bytes()})
		<-clientDone
		return nil
	}
	ct.run()
}

// A PRIORITY frame sent from the Stream callback's goroutine must follow
// the stream's HEADERS frame.
func TestClientConnWritePriority(t *testing.T) {
	update := PriorityParam{StreamDep: 0, Exclusive: true, Weight: 255}
	ct := newClientTester(t)
	clientDone := make(chan struct{})
	ct.client = func() error {
		defer close(clientDone)
		wrote := make(chan error, 1)
		v := &Verbatim{
			Fields: []hpack.HeaderField{
				{Name: ":method", Value: "GET"},
				{Name: ":authority", Value: "dummy.tld"},
				{Name: ":scheme", Value: "https"},
				{Name: ":path", Value: "/img.png"},
			},
			Stream: func(cc *ClientConn, id uint32) PriorityParam {
				go func() { wrote <- cc.WritePriority(id, update) }()
				return PriorityParam{Exclusive: true, Weight: 146}
			},
		}
		req, _ := http.NewRequest("GET", "https://dummy.tld/img.png", nil)
		req = req.WithContext(WithVerbatim(req.Context(), v))
		res, err := ct.tr.RoundTrip(req)
		if err != nil {
			return err
		}
		res.Body.Close()
		return <-wrote
	}
	ct.server = func() error {
		ct.fr.ReadMetaHeaders = hpack.NewDecoder(initialHeaderTableSize, nil)
		ct.greet()
		mh, err := ct.readMetaHeaders()
		if err != nil {
			return err
		}
		f, err := ct.readNonSettingsFrame()
		if err != nil {
			return err
		}
		pf, ok := f.(*PriorityFrame)
		if !ok || pf.StreamID != mh.StreamID || pf.PriorityParam != update {
			return fmt.Errorf("got %v after HEADERS, want PRIORITY %v for stream %d", f, update, mh.StreamID)
		}
		var buf bytes.Buffer
		hpack.NewEncoder(&buf).WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
		ct.fr.WriteHeaders(HeadersFrameParam{StreamID: mh.StreamID, EndHeaders: true, EndStream: true, BlockFragment: buf.Bytes()})
		<-clientDone
		return nil
	}
	ct.run()
}
