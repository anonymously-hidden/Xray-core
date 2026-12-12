package multiplex

import (
	"io"

	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
)

// encodeBatch moves up to four complete wire frames from raw caller custody.
// An offer without buffers contains metadata only.
func (s *Session) encodeBatch(mb *buf.MultiBuffer) (frames buf.MultiBuffer, err error) {
	stream := s.target.Network != net.Network_UDP
	if stream && (*mb).IsEmpty() {
		*mb = buf.ReleaseMulti(*mb)
	}
	for n := 0; n < 4 && (s.first || len(*mb) != 0); n++ {
		frame := buf.NewWithSize(1024)
		frames = append(frames, frame)
		meta := FrameMetadata{
			SessionID: s.ID, Target: s.target, GlobalID: s.globalID,
			Inbound: s.inbound, SessionStatus: SessionStatusKeep,
		}
		if s.first {
			s.first = false
			meta.SessionStatus = SessionStatusNew
		}
		if len(*mb) == 0 {
			return frames, meta.WriteTo(frame)
		}
		var chunk buf.MultiBuffer
		if stream {
			*mb, chunk = buf.SplitSize(*mb, 8*1024)
		} else {
			mb2, b := buf.SplitFirst(*mb)
			*mb = mb2
			chunk = buf.MultiBuffer{b}
		}
		if len(chunk) == 1 {
			frame.UDP = chunk[0].UDP
		}
		frames = append(frames, chunk...)
		meta.Option.Set(OptionData)
		if err := meta.WriteTo(frame); err != nil {
			return frames, err
		}
		if _, err := serial.WriteUint16(frame, uint16(chunk.Len())); err != nil {
			return frames, err
		}
	}
	return frames, nil
}

// encodeOneFrame moves at most one complete wire frame from raw caller custody
// into its own MultiBuffer (mb[0] = metadata + optional u16 length, mb[1:] = payload).
// Returns (nil, nil) when there is nothing left to encode.
func (s *Session) encodeOneFrame(mb *buf.MultiBuffer) (buf.MultiBuffer, error) {
	stream := s.target.Network != net.Network_UDP
	if stream && (*mb).IsEmpty() {
		*mb = buf.ReleaseMulti(*mb)
	}
	if !s.first && len(*mb) == 0 {
		return nil, nil
	}
	frame := buf.NewWithSize(1024)
	meta := FrameMetadata{
		SessionID: s.ID, Target: s.target, GlobalID: s.globalID,
		Inbound: s.inbound, SessionStatus: SessionStatusKeep,
	}
	if s.first {
		s.first = false
		meta.SessionStatus = SessionStatusNew
	}
	if len(*mb) == 0 {
		if err := meta.WriteTo(frame); err != nil {
			frame.Release()
			return nil, err
		}
		return buf.MultiBuffer{frame}, nil
	}
	var chunk buf.MultiBuffer
	if stream {
		*mb, chunk = buf.SplitSize(*mb, 8*1024)
	} else {
		mb2, b := buf.SplitFirst(*mb)
		*mb = mb2
		chunk = buf.MultiBuffer{b}
	}
	if len(chunk) == 1 {
		frame.UDP = chunk[0].UDP
	}
	frames := make(buf.MultiBuffer, 0, len(chunk)+1)
	frames = append(frames, frame)
	frames = append(frames, chunk...)
	meta.Option.Set(OptionData)
	if err := meta.WriteTo(frame); err != nil {
		buf.ReleaseMulti(frames)
		return nil, err
	}
	if _, err := serial.WriteUint16(frame, uint16(chunk.Len())); err != nil {
		buf.ReleaseMulti(frames)
		return nil, err
	}
	return frames, nil
}

// writeFrames encodes up to limit frames (or all remaining frames when limit <= 0)
// from *mb and writes each frame to dst in its own WriteMultiBuffer call.
func (s *Session) writeFrames(dst buf.Writer, mb *buf.MultiBuffer, limit int) error {
	for n := 0; limit <= 0 || n < limit; n++ {
		if s.isClosed() {
			*mb = buf.ReleaseMulti(*mb)
			return io.ErrClosedPipe
		}
		frame, err := s.encodeOneFrame(mb)
		if err != nil {
			return err
		}
		if len(frame) == 0 {
			return nil
		}
		if err := dst.WriteMultiBuffer(frame); err != nil {
			return err
		}
	}
	return nil
}

func endFrame(id uint16, failed bool) buf.MultiBuffer {
	meta := FrameMetadata{SessionID: id, SessionStatus: SessionStatusEnd}
	if failed {
		meta.Option.Set(OptionError)
	}
	frame := buf.NewWithSize(1024)
	common.Must(meta.WriteTo(frame))
	return buf.MultiBuffer{frame}
}
