package alarm

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ygelfand/libcountertop/pkg/assistant/alarm"
	"github.com/ygelfand/libcountertop/pkg/audio/mix"
	"github.com/ygelfand/libcountertop/pkg/audio/resample"
	"github.com/ygelfand/libcountertop/pkg/media/cast"
	"github.com/ygelfand/libcountertop/pkg/media/playback"
	"github.com/ygelfand/libcountertop/pkg/media/urlplayer"
	"github.com/ygelfand/libcountertop/pkg/runtime/safe"

	"github.com/ygelfand/echolocal/internal/config"
	"github.com/ygelfand/echolocal/internal/hardware/speaker"
)

const (
	streamReadFrames = 2048
	streamMaxQueued  = speaker.Rate / 2
	streamPaceWait   = 25 * time.Millisecond
)

type streamLane interface {
	Play(samples []int16)
	Queued() int
	Drain()
}

func openStream(ctx context.Context, url string, initialGain float64) (alarm.StreamSession, error) {
	return openStreamOnLane(ctx, url, initialGain, speaker.Get().Lane(config.StreamAlerts))
}

func openStreamOnLane(
	ctx context.Context,
	url string,
	initialGain float64,
	lane streamLane,
) (alarm.StreamSession, error) {
	sCtx, cancel := context.WithCancel(ctx)
	s := &streamSession{
		ctx:    sCtx,
		cancel: cancel,
		lane:   lane,
		failed: make(chan error, 1),
	}
	s.SetGain(initialGain)

	out := &streamOutput{s: s}
	player := urlplayer.New(urlplayer.Options{
		Output: out,
		Resample: func(from int) func([]int16) []int16 {
			return resample.NewRational(from, speaker.Rate, speaker.Channels).Run
		},
		Finished: func() {
			s.fail(io.EOF)
		},
	})
	s.player = player

	media := cast.Media{
		ContentID:  url,
		ContentURL: url,
		StreamType: "LIVE",
	}
	if err := player.Load(media, 0, true); err != nil {
		cancel()
		return nil, err
	}
	return s, nil
}

type streamSession struct {
	ctx    context.Context
	cancel context.CancelFunc
	lane   streamLane
	player *urlplayer.Player

	gainBits      atomic.Uint64
	framesWritten atomic.Int64
	stopped       atomic.Bool

	failOnce sync.Once
	failed   chan error

	mu     sync.Mutex
	active context.CancelFunc
}

var _ alarm.StreamSession = (*streamSession)(nil)

func (s *streamSession) SetGain(gain float64) {
	clamped := min(max(gain, 0), 1)
	s.gainBits.Store(math.Float64bits(clamped))
}

func (s *streamSession) gain() float64 {
	return math.Float64frombits(s.gainBits.Load())
}

func (s *streamSession) Progress() (time.Duration, bool) {
	frames := s.framesWritten.Load()
	if frames <= 0 || s.stopped.Load() {
		return 0, false
	}
	return time.Duration(frames) * time.Second / speaker.Rate, true
}

func (s *streamSession) Failed() <-chan error { return s.failed }

func (s *streamSession) Stop() {
	if !s.stopped.Swap(true) {
		s.cancel()
		s.mu.Lock()
		active := s.active
		s.active = nil
		s.mu.Unlock()
		if active != nil {
			active()
		}
		if s.player != nil {
			_ = s.player.Stop()
		}
		if s.lane != nil {
			s.lane.Drain()
		}
	}
}

func (s *streamSession) fail(err error) {
	if s.stopped.Load() || s.ctx.Err() != nil {
		return
	}
	if err == nil {
		err = errors.New("alarm stream ended")
	}
	s.failOnce.Do(func() {
		select {
		case s.failed <- err:
		default:
		}
	})
}

type streamOutput struct{ s *streamSession }

var _ playback.Output = (*streamOutput)(nil)

func (o *streamOutput) Attend(*playback.Session) {}

func (o *streamOutput) Failed(err error) { o.s.fail(err) }

func (o *streamOutput) Play(src playback.Source) {
	s := o.s
	s.mu.Lock()
	if s.active != nil {
		s.active()
	}
	if s.stopped.Load() || s.ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	readCtx, readCancel := context.WithCancel(s.ctx)
	s.active = readCancel
	s.mu.Unlock()

	safe.Go("alarm radio stream", func() {
		defer readCancel()
		buf := make([]int16, streamReadFrames*speaker.Channels)
		for {
			if err := readCtx.Err(); err != nil {
				return
			}
			for s.lane != nil && s.lane.Queued() >= streamMaxQueued {
				select {
				case <-readCtx.Done():
					return
				case <-time.After(streamPaceWait):
				}
			}
			n, err := src.Read(readCtx, buf)
			if n > 0 && readCtx.Err() == nil {
				scaled := mix.Scale(buf[:n], s.gain())
				if s.lane != nil {
					s.lane.Play(scaled)
				}
				s.framesWritten.Add(int64(n / speaker.Channels))
			}
			if err != nil {
				if readCtx.Err() == nil && !s.stopped.Load() {
					slog.Warn("alarm radio stream read ended", "err", err)
					s.fail(err)
				}
				return
			}
		}
	})
}

func (o *streamOutput) Stop(playback.Source) {
	s := o.s
	s.mu.Lock()
	if s.active != nil {
		s.active()
		s.active = nil
	}
	s.mu.Unlock()
	if s.lane != nil {
		s.lane.Drain()
	}
}

func (o *streamOutput) Handoff(src playback.Source) { o.Stop(src) }
func (o *streamOutput) Pause(playback.Source)       {}
func (o *streamOutput) Resume(playback.Source)      {}
func (o *streamOutput) Changed(playback.Source)     {}

func (o *streamOutput) Position(playback.Source) (time.Duration, bool) {
	played, _ := o.s.Progress()
	return played, false
}

func (o *streamOutput) Behind(playback.Source) time.Duration { return 0 }
