package main

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

const (
	archiveLimit = 48 * 1024 * 1024
	payloadLimit = 192 * 1024 * 1024
)

type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r contextReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(b)
}

func pinnedArchive(ctx context.Context, source, snapshot, digest string) error {
	metadata, err := os.Lstat(source)
	if err != nil || !metadata.Mode().IsRegular() || metadata.Size() <= 0 || metadata.Size() > archiveLimit {
		return errors.New("fixture archive must be a bounded regular file")
	}
	in, err := os.Open(source)
	if err != nil {
		return errors.New("cannot open fixture archive")
	}
	defer in.Close()
	opened, err := in.Stat()
	if err != nil || !os.SameFile(metadata, opened) {
		return errors.New("fixture archive changed before opening")
	}
	out, err := os.OpenFile(snapshot, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errors.New("cannot stage fixture archive")
	}
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(h, out), io.LimitReader(contextReader{ctx, in}, archiveLimit+1))
	closeErr := out.Close()
	if copyErr != nil || closeErr != nil || n != opened.Size() || n > archiveLimit || hex.EncodeToString(h.Sum(nil)) != digest {
		return errors.New("fixture archive does not match the pinned SHA-256")
	}
	return nil
}

func unpack(ctx context.Context, archive, dir, selected string) error {
	in, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer in.Close()
	reader, err := gzip.NewReader(contextReader{ctx, in})
	if err != nil {
		return err
	}
	defer reader.Close()
	tr := tar.NewReader(reader)
	found := false
	left := int64(payloadLimit)
	for entries := 0; ; entries++ {
		header, err := tr.Next()
		if err == io.EOF {
			if selected != "" && !found {
				return errors.New("fixture is missing the pinned server member")
			}
			return nil
		}
		if err != nil || entries >= 512 || header.Size < 0 || header.Size > left {
			return errors.New("invalid or oversized fixture contents")
		}
		left -= header.Size
		if selected != "" && header.Name != selected {
			continue
		}
		name := strings.TrimSuffix(header.Name, "/")
		if selected != "" {
			name = path.Base(selected)
		}
		if !filepath.IsLocal(filepath.FromSlash(name)) || path.Clean(name) != name || strings.ContainsAny(name, "\\:") || name == "." {
			return errors.New("unsafe fixture archive path")
		}
		target := filepath.Join(dir, filepath.FromSlash(name))
		switch {
		case selected == "" && header.Typeflag == tar.TypeDir:
			if err := os.MkdirAll(target, 0700); err != nil {
				return err
			}
		case header.Typeflag == tar.TypeReg || header.Typeflag == tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
				return err
			}
			mode := os.FileMode(0600)
			if selected != "" {
				mode = 0700
			}
			out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(out, tr)
			if err := errors.Join(copyErr, out.Close()); err != nil {
				return err
			}
			found = true
		default:
			return errors.New("unsupported fixture archive member")
		}
	}
}
