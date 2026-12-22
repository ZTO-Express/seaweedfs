package weed_server

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/protobuf/proto"
)

type authTestVolume string

func (v authTestVolume) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return func(fid string) ([]string, error) { return []string{string(v) + "/" + fid}, nil }
}

func TestFilerVolumeBasicAuth(t *testing.T) {
	const body = "signed document"
	fs := &FilerServer{option: &FilerOption{Username: "local", Password: "test-only"}, volumeGuard: &security.Guard{}}
	data := &filer_pb.FileChunk{FileId: "data", Size: uint64(len(body))}
	manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: []*filer_pb.FileChunk{data}})
	if err != nil {
		t.Fatal(err)
	}
	key := util.GenCipherKey()
	encrypted, err := util.Encrypt([]byte(body), key)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pw, ok := r.BasicAuth()
		if !ok || user != "local" || pw != "test-only" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/upload":
			if r.Method != http.MethodPost {
				t.Errorf("unexpected method %s", r.Method)
			}
			io.Copy(io.Discard, r.Body)
			io.WriteString(w, `{"size":15}`)
		case "/manifest":
			w.Write(manifest)
		case "/data":
			if r.Header.Get("Range") != "bytes=2-6" {
				t.Error("missing range")
			}
			w.WriteHeader(206)
			io.WriteString(w, body[2:7])
		case "/encrypted":
			w.Write(encrypted)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	if _, err, _ := fs.doUpload(server.URL+"/upload", strings.NewReader(body), "file.pdf", "application/pdf", nil, ""); err != nil {
		t.Fatal(err)
	}
	for _, chunk := range []*filer_pb.FileChunk{{FileId: "manifest", IsChunkManifest: true, Size: data.Size}, {FileId: "encrypted", CipherKey: key, Size: data.Size}} {
		stream, err := filer.PrepareStreamContentWithAuth(authTestVolume(server.URL), fs.volumeReadAuth, []*filer_pb.FileChunk{chunk}, 2, 5, 0)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err = stream(&buf); err != nil || buf.String() != body[2:7] {
			t.Fatalf("%s: read %q, error %v", chunk.FileId, buf.String(), err)
		}
	}
	fs.option.Password = "wrong"
	stream, err := filer.PrepareStreamContentWithAuth(authTestVolume(server.URL), fs.volumeReadAuth, []*filer_pb.FileChunk{data}, 2, 5, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err = stream(io.Discard); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("expected 401, got %v", err)
	}
}

func TestFilerVolumeAuthSelection(t *testing.T) {
	fs := &FilerServer{option: &FilerOption{}, volumeGuard: &security.Guard{}}
	for _, pair := range [][2]string{{"", ""}, {"local", ""}, {"", "test-only"}} {
		fs.option.Username, fs.option.Password = pair[0], pair[1]
		if fs.volumeReadAuth("1,0100000000") != "" || fs.volumeBasicAuth() != "" {
			t.Fatal("unexpected credentials")
		}
	}
	fs.option.Username = "local"
	fs.volumeGuard.ReadSigningKey = security.SigningKey("local-test-key")
	if !strings.HasPrefix(fs.volumeReadAuth("1,0100000000"), "BEARER ") {
		t.Fatal("configured JWT must take priority")
	}
}
