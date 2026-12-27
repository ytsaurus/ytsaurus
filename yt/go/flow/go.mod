// The Flow Go SDK is a module of its own so that it can be released at the Flow
// version: the tag flow/X.Y.Z is mirrored as yt/go/flow/vX.Y.Z.
//
// This file also carves the flow subtree out of go.ytsaurus.tech/yt/go. The required
// yt/go version must therefore be one that is released after the carve-out: an earlier
// release still ships the flow packages and makes every import of them ambiguous.
// Inside this repository the module builds against the in-tree yt/go instead, through
// the replace directive below; a consumer ignores the directive and gets the required
// release.
module go.ytsaurus.tech/yt/go/flow

go 1.26.0

require (
	github.com/google/pprof v0.0.0-20250607225305-033d6d78b36a
	github.com/stretchr/testify v1.12.1
	go.ytsaurus.tech/library/go/core/log v0.0.5
	go.ytsaurus.tech/library/go/core/xerrors v0.0.4
	go.ytsaurus.tech/yt/go v0.0.38
	google.golang.org/grpc v1.85.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/andybalholm/brotli v1.1.1 // indirect
	github.com/gofrs/uuid v4.4.0+incompatible // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/golang/snappy v1.0.0 // indirect
	github.com/klauspost/compress v1.20.2 // indirect
	github.com/pierrec/lz4/v4 v4.1.22 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.27.0 // indirect
	go.yaml.in/yaml/v3 v3.0.5 // indirect
	go.ytsaurus.tech/library/go/ptr v0.0.2 // indirect
	go.ytsaurus.tech/library/go/x/xreflect v0.0.3 // indirect
	go.ytsaurus.tech/library/go/x/xruntime v0.0.4 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	golang.org/x/xerrors v0.0.0-20240903120638-7835f813f4da // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
)

replace go.ytsaurus.tech/yt/go => ../
