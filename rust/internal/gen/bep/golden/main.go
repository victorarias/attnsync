// Command golden writes the protobuf encoding of a representative instance
// of every message in internal/gen/bep and internal/gen/dbproto, encoded by
// the Go generated code, as golden files for the Rust conversion's tests
// (rust/internal/gen/{bep,dbproto}/src/golden_test.rs build the same values).
//
// Regenerate from the repository root with:
//
//	go run ./rust/internal/gen/bep/golden
package main

import (
	"math"
	"os"
	"path/filepath"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/victorarias/syncthing/internal/gen/bep"
	"github.com/victorarias/syncthing/internal/gen/dbproto"
)

func main() {
	// Paths are from the repository root, where the command must run.
	genDir := filepath.Join("rust", "internal", "gen")
	if _, err := os.Stat(genDir); err != nil {
		panic("run from the repository root: " + err.Error())
	}
	bepDir := filepath.Join(genDir, "bep", "testdata")
	dbDir := filepath.Join(genDir, "dbproto", "testdata")

	write(bepDir, "Hello", hello())
	write(bepDir, "Header", header())
	write(bepDir, "ClusterConfig", clusterConfig())
	write(bepDir, "Folder", folder())
	write(bepDir, "Device", device())
	write(bepDir, "Index", index())
	write(bepDir, "IndexUpdate", indexUpdate())
	write(bepDir, "FileInfo", fileInfo())
	write(bepDir, "FileInfo_empty_nested", fileInfoEmptyNested())
	write(bepDir, "BlockInfo", blockInfo(1))
	write(bepDir, "Vector", vector())
	write(bepDir, "Counter", counter())
	write(bepDir, "PlatformData", platformData())
	write(bepDir, "UnixData", unixData())
	write(bepDir, "WindowsData", windowsData())
	write(bepDir, "XattrData", xattrData())
	write(bepDir, "Xattr", xattr())
	write(bepDir, "Request", request())
	write(bepDir, "Response", response())
	write(bepDir, "DownloadProgress", downloadProgress())
	write(bepDir, "FileDownloadProgressUpdate", fileDownloadProgressUpdate())
	write(bepDir, "Ping", &bep.Ping{})
	write(bepDir, "Close", closeMsg())

	write(dbDir, "FileInfoTruncated", fileInfoTruncated())
	write(dbDir, "FileVersion", fileVersion())
	write(dbDir, "VersionList", versionList())
	write(dbDir, "BlockList", blockList())
	write(dbDir, "IndirectionHashesOnly", indirectionHashesOnly())
	write(dbDir, "Counts", counts())
	write(dbDir, "CountsSet", countsSet())
	write(dbDir, "ObservedFolder", observedFolder())
	write(dbDir, "ObservedDevice", observedDevice())
}

func write(dir, name string, m proto.Message) {
	bs, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		panic(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".pb"), bs, 0o644); err != nil {
		panic(err)
	}
}

// --- bep ---

func hello() *bep.Hello {
	return &bep.Hello{
		DeviceName:     "laptop ✓",
		ClientName:     "syncthing",
		ClientVersion:  "v2.0.0-attn",
		NumConnections: -3,
		Timestamp:      math.MinInt64,
	}
}

func header() *bep.Header {
	return &bep.Header{
		Type:        bep.MessageType_MESSAGE_TYPE_CLOSE,
		Compression: bep.MessageCompression_MESSAGE_COMPRESSION_LZ4,
	}
}

func clusterConfig() *bep.ClusterConfig {
	return &bep.ClusterConfig{
		Folders:   []*bep.Folder{folder(), {Id: "empty"}},
		Secondary: true,
	}
}

func folder() *bep.Folder {
	return &bep.Folder{
		Id:         "abcd-1234",
		Label:      "Notebook",
		Type:       bep.FolderType_FOLDER_TYPE_RECEIVE_ENCRYPTED,
		StopReason: bep.FolderStopReason_FOLDER_STOP_REASON_PAUSED,
		Devices:    []*bep.Device{device(), {Name: "bare"}},
	}
}

func device() *bep.Device {
	return &bep.Device{
		Id:                       []byte{0x00, 0x01, 0xfe, 0xff, 0x80, 0x7f},
		Name:                     "phone",
		Addresses:                []string{"dynamic", "tcp://192.0.2.1:22000", ""},
		Compression:              bep.Compression_COMPRESSION_ALWAYS,
		CertName:                 "syncthing",
		MaxSequence:              math.MaxInt64,
		Introducer:               true,
		IndexId:                  math.MaxUint64,
		SkipIntroductionRemovals: true,
		EncryptionPasswordToken:  []byte("token"),
	}
}

func index() *bep.Index {
	return &bep.Index{
		Folder:       "abcd-1234",
		Files:        []*bep.FileInfo{fileInfo(), {Name: "plain"}},
		LastSequence: 1 << 40,
	}
}

func indexUpdate() *bep.IndexUpdate {
	return &bep.IndexUpdate{
		Folder:       "abcd-1234",
		Files:        []*bep.FileInfo{fileInfo()},
		LastSequence: 99,
		PrevSequence: -1,
	}
}

func fileInfo() *bep.FileInfo {
	return &bep.FileInfo{
		Name:                  "dir/file name.txt",
		Size:                  1 << 33,
		ModifiedS:             -62135596800,
		ModifiedBy:            0xdeadbeefcafebabe,
		Version:               vector(),
		Sequence:              123456789,
		Blocks:                []*bep.BlockInfo{blockInfo(0), blockInfo(1)},
		SymlinkTarget:         []byte("../target"),
		BlocksHash:            []byte{0xaa, 0xbb},
		PreviousBlocksHash:    []byte{0xcc},
		Encrypted:             []byte{0x00},
		Type:                  bep.FileInfoType_FILE_INFO_TYPE_SYMLINK,
		Permissions:           0o755,
		ModifiedNs:            999999999,
		BlockSize:             128 << 10,
		Platform:              platformData(),
		LocalFlags:            math.MaxUint32,
		VersionHash:           []byte{0x01, 0x02, 0x03},
		EncryptionTrailerSize: math.MinInt32,
		Deleted:               true,
		Invalid:               true,
		NoPermissions:         true,
	}
}

// Set-but-empty nested messages encode as a zero-length field; unset ones
// are absent.
func fileInfoEmptyNested() *bep.FileInfo {
	return &bep.FileInfo{
		Name:     "empty-nested",
		Version:  &bep.Vector{},
		Platform: &bep.PlatformData{Unix: &bep.UnixData{}},
	}
}

func blockInfo(i int) *bep.BlockInfo {
	return &bep.BlockInfo{
		Hash:   []byte{byte(i), 0x10, 0x20, 0x30},
		Offset: int64(i) * (128 << 10),
		Size:   -int32(i) - 1,
	}
}

func vector() *bep.Vector {
	return &bep.Vector{Counters: []*bep.Counter{counter(), {Id: 1}, {Value: 1}}}
}

func counter() *bep.Counter {
	return &bep.Counter{Id: math.MaxUint64, Value: 1 << 63}
}

func platformData() *bep.PlatformData {
	return &bep.PlatformData{
		Unix:    unixData(),
		Windows: windowsData(),
		Linux:   xattrData(),
		Darwin:  &bep.XattrData{},
		Netbsd:  &bep.XattrData{Xattrs: []*bep.Xattr{{Name: "n"}}},
	}
}

func unixData() *bep.UnixData {
	return &bep.UnixData{OwnerName: "victor", GroupName: "staff", Uid: 501, Gid: -2}
}

func windowsData() *bep.WindowsData {
	return &bep.WindowsData{OwnerName: "Administrators", OwnerIsGroup: true}
}

func xattrData() *bep.XattrData {
	return &bep.XattrData{Xattrs: []*bep.Xattr{xattr(), {Name: "user.empty"}}}
}

func xattr() *bep.Xattr {
	return &bep.Xattr{Name: "user.attn", Value: []byte{0x00, 0xff, 0x00}}
}

func request() *bep.Request {
	return &bep.Request{
		Id:            math.MaxInt32,
		Folder:        "abcd-1234",
		Name:          "dir/file name.txt",
		Offset:        1 << 50,
		Size:          131072,
		Hash:          []byte{0x01, 0x02},
		FromTemporary: true,
		BlockNo:       -7,
	}
}

func response() *bep.Response {
	return &bep.Response{
		Id:   math.MinInt32,
		Data: []byte("block data \x00\x01"),
		Code: bep.ErrorCode_ERROR_CODE_INVALID_FILE,
	}
}

func downloadProgress() *bep.DownloadProgress {
	return &bep.DownloadProgress{
		Folder:  "abcd-1234",
		Updates: []*bep.FileDownloadProgressUpdate{fileDownloadProgressUpdate(), {Name: "forgotten", UpdateType: bep.FileDownloadProgressUpdateType_FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_FORGET}},
	}
}

func fileDownloadProgressUpdate() *bep.FileDownloadProgressUpdate {
	return &bep.FileDownloadProgressUpdate{
		UpdateType:   bep.FileDownloadProgressUpdateType_FILE_DOWNLOAD_PROGRESS_UPDATE_TYPE_APPEND,
		Name:         "dir/file name.txt",
		Version:      vector(),
		BlockIndexes: []int32{0, 1, -1, math.MaxInt32, math.MinInt32, 0},
		BlockSize:    131072,
	}
}

func closeMsg() *bep.Close {
	return &bep.Close{Reason: "read timeout"}
}

// --- dbproto ---

func fileInfoTruncated() *dbproto.FileInfoTruncated {
	f := fileInfo()
	return &dbproto.FileInfoTruncated{
		Name:                  f.Name,
		Size:                  f.Size,
		ModifiedS:             f.ModifiedS,
		ModifiedBy:            f.ModifiedBy,
		Version:               f.Version,
		Sequence:              f.Sequence,
		SymlinkTarget:         f.SymlinkTarget,
		BlocksHash:            f.BlocksHash,
		PreviousBlocksHash:    f.PreviousBlocksHash,
		Encrypted:             f.Encrypted,
		Type:                  f.Type,
		Permissions:           f.Permissions,
		ModifiedNs:            f.ModifiedNs,
		BlockSize:             f.BlockSize,
		Platform:              f.Platform,
		LocalFlags:            f.LocalFlags,
		VersionHash:           f.VersionHash,
		EncryptionTrailerSize: f.EncryptionTrailerSize,
		Deleted:               f.Deleted,
		Invalid:               f.Invalid,
		NoPermissions:         f.NoPermissions,
	}
}

func fileVersion() *dbproto.FileVersion {
	return &dbproto.FileVersion{
		Version:        vector(),
		Deleted:        true,
		Devices:        [][]byte{{0x01, 0x02}, {}, {0xff}},
		InvalidDevices: [][]byte{{0x03}},
	}
}

func versionList() *dbproto.VersionList {
	return &dbproto.VersionList{Versions: []*dbproto.FileVersion{fileVersion(), {}}}
}

func blockList() *dbproto.BlockList {
	return &dbproto.BlockList{Blocks: []*bep.BlockInfo{blockInfo(0), blockInfo(1), blockInfo(2)}}
}

func indirectionHashesOnly() *dbproto.IndirectionHashesOnly {
	return &dbproto.IndirectionHashesOnly{BlocksHash: []byte{0xaa, 0xbb}, VersionHash: []byte{0x01, 0x02, 0x03}}
}

func counts() *dbproto.Counts {
	return &dbproto.Counts{
		Files:       math.MaxInt32,
		Directories: 12,
		Symlinks:    -1,
		Deleted:     3,
		Bytes:       math.MaxInt64,
		Sequence:    math.MinInt64,
		DeviceId:    []byte{0x10, 0x20},
		LocalFlags:  1 << 31,
	}
}

func countsSet() *dbproto.CountsSet {
	return &dbproto.CountsSet{Counts: []*dbproto.Counts{counts(), {}}, Created: 1734700000123456789}
}

func observedFolder() *dbproto.ObservedFolder {
	return &dbproto.ObservedFolder{
		Time:             &timestamppb.Timestamp{Seconds: 1734700000, Nanos: 999999999},
		Label:            "Notebook",
		ReceiveEncrypted: true,
		RemoteEncrypted:  true,
	}
}

func observedDevice() *dbproto.ObservedDevice {
	return &dbproto.ObservedDevice{
		Time:    &timestamppb.Timestamp{Seconds: -62135596800},
		Name:    "phone",
		Address: "tcp://192.0.2.1:22000",
	}
}
