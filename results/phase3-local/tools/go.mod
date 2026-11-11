module evaltools

go 1.27.3

require (
	github.com/HomeslicePorkchop/pulsesync-backend v0.0.0
	github.com/coder/websocket v1.8.15
	github.com/twmb/franz-go v1.22.2
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/klauspost/compress v1.20.3 // indirect
	github.com/pierrec/lz4/v4 v4.1.33 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.0 // indirect
)

replace github.com/HomeslicePorkchop/pulsesync-backend => ../../../../pulsesync-backend
