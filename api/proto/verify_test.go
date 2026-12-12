package protocontract_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

const protoPath = "nexvox/v1/message.proto"

// TestLocalProtobufContract runs real protoc against the source checkout, with no downloads.
// TestLocalProtobufContract 使用真实 protoc 校验源码工作区，不下载任何工具。
func TestLocalProtobufContract(t *testing.T) {
	protoc, enabled := os.LookupEnv("NEXVOX_LOCAL_PROTOC")
	if !enabled {
		t.Skip("set NEXVOX_LOCAL_PROTOC to the absolute trusted protoc 37.0 executable")
	}
	if !filepath.IsAbs(protoc) {
		t.Fatal("provide an absolute trusted protoc 37.0 executable")
	}
	if info, err := os.Stat(protoc); err != nil || !info.Mode().IsRegular() {
		t.Fatal("trusted protoc executable is unavailable")
	}
	include := os.Getenv("PROTOC_INCLUDE")
	if include != "" {
		if info, err := os.Stat(include); !filepath.IsAbs(include) || err != nil || !info.IsDir() {
			t.Fatal("provide an absolute protoc include directory")
		}
	}
	work := t.TempDir()
	root, err := filepath.Abs(".")
	if err != nil {
		t.Fatal("resolve protobuf source directory")
	}
	use := func(input []byte, args ...string) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, protoc, args...)
		cmd.Dir = work
		cmd.WaitDelay = 2 * time.Second
		cmd.Env = []string{"HOME=" + work, "TMPDIR=" + work, "TEMP=" + work, "TMP=" + work, "LANG=C", "LC_ALL=C"}
		if runtime.GOOS == "windows" {
			cmd.Env = append(cmd.Env, "USERPROFILE="+work)
			if root := os.Getenv("SystemRoot"); root != "" {
				cmd.Env = append(cmd.Env, "SystemRoot="+root)
			}
		}
		cmd.Stdin = bytes.NewReader(input)
		result, err := cmd.Output()
		if err != nil {
			t.Fatal("native protoc command failed")
		}
		return result
	}
	if version := use(nil, "--version"); strings.TrimSpace(string(version)) != "libprotoc 37.0" {
		t.Fatal("wrong protoc version")
	}
	cpp, csharp := filepath.Join(work, "cpp"), filepath.Join(work, "csharp")
	for _, dir := range []string{cpp, csharp} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	descriptor := filepath.Join(work, "contract.pb")
	protoArgs := []string{"-I" + root, "--fatal_warnings"}
	if include != "" {
		protoArgs = append(protoArgs, "-I"+include)
	}
	use(nil, append(protoArgs, "--include_imports", "--descriptor_set_out="+descriptor, "--cpp_out="+cpp, "--csharp_out="+csharp, protoPath)...)
	for _, path := range []string{
		filepath.Join(cpp, "nexvox", "v1", "message.pb.h"), filepath.Join(cpp, "nexvox", "v1", "message.pb.cc"), filepath.Join(csharp, "Message.cs"),
	} {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			t.Fatal("expected nonempty C++ and C# generation")
		}
	}
	raw, err := os.ReadFile(descriptor)
	if err != nil {
		t.Fatal("read regenerated descriptors")
	}
	assertLocalDescriptor(t, raw)
	var hashes bytes.Buffer
	for _, fixture := range []struct{ protoType, id string }{
		{"SendMessageRequest", "send_message"}, {"ListMessagesRequest", "list_messages"}, {"SendMessageResponse", "send_result"},
	} {
		msgType := "nexvox.v1." + fixture.protoType
		input, err := os.ReadFile(filepath.Join(root, "testdata", fixture.id+".textproto"))
		if err != nil {
			t.Fatal("read synthetic text fixture")
		}
		wire := use(input, append(protoArgs, "--encode="+msgType, protoPath)...)
		if len(wire) == 0 || !sameContractText(input, use(wire, append(protoArgs, "--decode="+msgType, protoPath)...)) {
			t.Fatalf("native protobuf round trip differs: %s", fixture.id)
		}
		fmt.Fprintf(&hashes, "%s %x\n", fixture.id, wire)
	}
	golden, err := os.ReadFile(filepath.Join(root, "testdata", "v1_wire.hex"))
	if err != nil || !sameContractText(golden, hashes.Bytes()) {
		t.Fatal("native protobuf wire bytes differ from golden")
	}
}

func assertLocalDescriptor(t *testing.T, raw []byte) {
	t.Helper()
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(raw, &set); err != nil {
		t.Fatal("invalid generated file descriptors")
	}
	var selected *descriptorpb.FileDescriptorProto
	for _, file := range set.GetFile() {
		if file.GetName() != protoPath {
			continue
		}
		if selected != nil {
			t.Fatal("duplicate NexVox descriptor")
		}
		selected = file
	}
	if selected.GetPackage() != "nexvox.v1" || len(selected.GetService()) != 1 {
		t.Fatal("wrong NexVox contract descriptor")
	}
	service := selected.GetService()[0]
	if service.GetName() != "MessageService" || len(service.GetMethod()) != 2 {
		t.Fatal("wrong message service")
	}
	for i, name := range []string{"SendMessage", "ListMessages"} {
		method := service.GetMethod()[i]
		if method.GetName() != name || method.GetInputType() != ".nexvox.v1."+name+"Request" ||
			method.GetOutputType() != ".nexvox.v1."+name+"Response" || method.GetClientStreaming() || method.GetServerStreaming() {
			t.Fatal("wrong unary message-method descriptor")
		}
	}
}

// sameContractText normalizes only Windows text line endings, never protobuf bytes.
// sameContractText 仅归一化 Windows 文本行尾，绝不修改 Protobuf 字节。
func sameContractText(left, right []byte) bool {
	return bytes.Equal(bytes.ReplaceAll(left, []byte("\r\n"), []byte("\n")),
		bytes.ReplaceAll(right, []byte("\r\n"), []byte("\n")))
}
