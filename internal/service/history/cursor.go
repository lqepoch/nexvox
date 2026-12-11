package history

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const (
	cursorVersion    = 1
	durableVersion   = 2
	authorityBytes   = 12
	cursorTokenMax   = 512
	timeBytes        = 12
	fixedCursorBytes = 1 + 3*timeBytes
	maxLocalTokens   = 1 << 31
)

type cursorState struct {
	issued, expires time.Time
	after           Anchor
	authority       AuthorityBinding
}

type cursorCodec struct {
	aead cipher.AEAD
	used atomic.Uint64
}

func newCursorCodec(key []byte) (*cursorCodec, error) {
	if len(key) != 32 {
		return nil, errors.New("invalid AES-256 cursor key")
	}
	var populated byte
	for _, value := range key {
		populated |= value
	}
	if populated == 0 {
		return nil, errors.New("invalid AES-256 cursor key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &cursorCodec{aead: aead}, nil
}

func putTime(dst []byte, t time.Time) []byte {
	dst = binary.BigEndian.AppendUint64(dst, uint64(t.Unix()))
	return binary.BigEndian.AppendUint32(dst, uint32(t.Nanosecond()))
}

func readTime(src []byte) (time.Time, bool) {
	sec, ns := int64(binary.BigEndian.Uint64(src[:8])), binary.BigEndian.Uint32(src[8:12])
	// Verify seconds before calling time.Unix to avoid unrepresentable ranges.
	// 在调用 time.Unix 前检查秒数，避免不可表示的范围。
	if sec < -62135596800 || sec > 253402300799 || ns >= 1_000_000_000 {
		return time.Time{}, false
	}
	value := time.Unix(sec, int64(ns)).UTC()
	return value, validTime(value)
}

func binding(actor Actor, route channel.WorldChannelKey, filter Filter, size uint32) []byte {
	// Associated data binds all request dimensions without exposing them in the token.
	// 附加认证数据绑定所有请求维度，但不会将其公开在游标中。
	data := []byte("nexvox-history-cursor-v1")
	for _, value := range []string{actor.Tenant.String(), actor.Subject,
		route.Tenant().String(), route.World().String(), route.Channel().String()} {
		data = binary.AppendUvarint(data, uint64(len(value)))
		data = append(data, value...)
	}
	data = putTime(data, filter.From)
	data = putTime(data, filter.Through)
	return binary.BigEndian.AppendUint32(data, size)
}

func (c *cursorCodec) seal(value cursorState, associated []byte) (string, bool) {
	if !validTime(value.issued) || !validTime(value.expires) || !validTime(value.after.AcceptedAt) ||
		value.after.ID.String() == "" {
		return "", false
	}
	// Stay below the random-nonce budget per local instance; provision aggregate key rotation separately.
	// 每实例低于随机 nonce 的预算；密钥须另行按全局总量轮换。
	for {
		used := c.used.Load()
		if used >= maxLocalTokens {
			return "", false
		}
		if c.used.CompareAndSwap(used, used+1) {
			break
		}
	}
	version := byte(cursorVersion)
	if value.authority.valid() {
		version = durableVersion
	} else if value.authority != (AuthorityBinding{}) {
		return "", false
	}
	payload := []byte{version}
	payload = putTime(payload, value.issued)
	payload = putTime(payload, value.expires)
	payload = putTime(payload, value.after.AcceptedAt)
	if version == durableVersion {
		payload = binary.BigEndian.AppendUint64(payload, value.authority.Revision)
		payload = binary.BigEndian.AppendUint32(payload, value.authority.Epoch)
	}
	payload = append(payload, value.after.ID.String()...)
	sealed := c.aead.Seal(nil, nil, payload, associated)
	return base64.RawURLEncoding.EncodeToString(sealed), true
}

func (c *cursorCodec) open(token string, associated []byte, now time.Time, ttl time.Duration, durable bool) (cursorState, bool) {
	if len(token) == 0 || len(token) > cursorTokenMax {
		return cursorState{}, false
	}
	for i := 0; i < len(token); i++ {
		ch := token[i]
		switch {
		case 'a' <= ch && ch <= 'z', 'A' <= ch && ch <= 'Z', '0' <= ch && ch <= '9', ch == '-', ch == '_':
		default:
			return cursorState{}, false
		}
	}
	sealed, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(sealed) < fixedCursorBytes+1+c.aead.Overhead() {
		return cursorState{}, false
	}
	data, err := c.aead.Open(nil, nil, sealed, associated)
	version, prefix := byte(cursorVersion), fixedCursorBytes
	if durable {
		version, prefix = durableVersion, prefix+authorityBytes
	}
	if err != nil || len(data) < prefix+1 || data[0] != version {
		return cursorState{}, false
	}
	issued, issuedOK := readTime(data[1:])
	expires, expiryOK := readTime(data[1+timeBytes:])
	at, anchorOK := readTime(data[1+2*timeBytes:])
	var authority AuthorityBinding
	if durable {
		authority = AuthorityBinding{binary.BigEndian.Uint64(data[fixedCursorBytes:]), binary.BigEndian.Uint32(data[fixedCursorBytes+8:])}
		if !authority.valid() {
			return cursorState{}, false
		}
	}
	id, idErr := message.ParseID(string(data[prefix:]))
	if !issuedOK || !expiryOK || !anchorOK || idErr != nil ||
		!expires.After(issued) || expires.Sub(issued) > ttl ||
		now.Before(issued) || !now.Before(expires) || at.After(issued) {
		return cursorState{}, false
	}
	return cursorState{issued: issued, expires: expires, after: Anchor{AcceptedAt: at, ID: id}, authority: authority}, true
}
