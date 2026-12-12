package alarm

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type fakeLane struct {
	mu      sync.Mutex
	samples []int16
	drained int
}

func (l *fakeLane) Play(s []int16) {
	l.mu.Lock()
	l.samples = append(l.samples, s...)
	l.mu.Unlock()
}

func (l *fakeLane) Queued() int { return 0 }

func (l *fakeLane) Drain() {
	l.mu.Lock()
	l.drained++
	l.mu.Unlock()
}

func (l *fakeLane) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.samples)
}

func makeWAV(rate, channels, frames int, amp int16) []byte {
	dataSize := frames * channels * 2
	var b bytes.Buffer
	b.WriteString("RIFF")
	_ = binary.Write(&b, binary.LittleEndian, uint32(36+dataSize))
	b.WriteString("WAVEfmt ")
	_ = binary.Write(&b, binary.LittleEndian, uint32(16))
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))
	_ = binary.Write(&b, binary.LittleEndian, uint16(channels))
	_ = binary.Write(&b, binary.LittleEndian, uint32(rate))
	_ = binary.Write(&b, binary.LittleEndian, uint32(rate*channels*2))
	_ = binary.Write(&b, binary.LittleEndian, uint16(channels*2))
	_ = binary.Write(&b, binary.LittleEndian, uint16(16))
	b.WriteString("data")
	_ = binary.Write(&b, binary.LittleEndian, uint32(dataSize))
	for range frames * channels {
		_ = binary.Write(&b, binary.LittleEndian, amp)
	}
	return b.Bytes()
}

func TestOpenStreamPlaysResampledAndScaledAudioAndReportsEOF(t *testing.T) {
	wav := makeWAV(48000, 2, 4800, 10000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "audio/wav")
		_, _ = w.Write(wav)
	}))
	defer srv.Close()

	lane := &fakeLane{}
	sess, err := openStreamOnLane(context.Background(), srv.URL+"/stream.wav", 0.5, lane)
	if err != nil {
		t.Fatalf("openStreamOnLane: %v", err)
	}
	defer sess.Stop()

	// Wait for stream to decode samples and report EOF on Failed().
	select {
	case err := <-sess.Failed():
		if err == nil {
			t.Fatal("expected non-nil error when stream ends unexpectedly")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for stream completion/failure signal")
	}

	if lane.count() == 0 {
		t.Fatal("no PCM samples pushed to speaker lane")
	}
	played, ok := sess.Progress()
	if !ok || played <= 0 {
		t.Errorf("Progress() = (%v, %v), want positive duration", played, ok)
	}
	// Verify gain scaling (10000 * 0.5 == 5000).
	lane.mu.Lock()
	peak := lane.samples[0]
	lane.mu.Unlock()
	if peak < 4900 || peak > 5100 {
		t.Errorf("scaled sample = %d, want ~5000", peak)
	}
}

func TestOpenStreamReportsHTTPFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	lane := &fakeLane{}
	sess, err := openStreamOnLane(context.Background(), srv.URL+"/bad.mp3", 0.5, lane)
	if err != nil {
		return // immediate error is also acceptable
	}
	defer sess.Stop()

	select {
	case err := <-sess.Failed():
		if err == nil {
			t.Fatal("expected non-nil error on HTTP 503")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for HTTP 503 stream failure")
	}
}
