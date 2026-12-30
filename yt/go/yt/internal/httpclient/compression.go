package httpclient

import (
	"fmt"

	"go.ytsaurus.tech/library/go/blockcodecs"
	_ "go.ytsaurus.tech/library/go/blockcodecs/all"
	"go.ytsaurus.tech/library/go/blockcodecs/blockzstd"
	"go.ytsaurus.tech/yt/go/yt"
)

// The registered zstd codecs create an encoder for every block of a request body. These ones reuse encoders.
var (
	pooledZSTDFastest           = newPooledZSTDCodec(1)
	pooledZSTDDefault           = newPooledZSTDCodec(3)
	pooledZSTDBetterCompression = newPooledZSTDCodec(7)
)

func findRequestCodec(codec yt.ClientCompressionCodec) (blockcodecs.Codec, error) {
	switch codec {
	case yt.ClientCodecZSTDFastest:
		return pooledZSTDFastest, nil
	case yt.ClientCodecZSTDDefault:
		return pooledZSTDDefault, nil
	case yt.ClientCodecZSTDBetterCompression:
		return pooledZSTDBetterCompression, nil
	}
	name, ok := codec.BlockCodec()
	if !ok {
		return nil, fmt.Errorf("unsupported compression codec %d", codec)
	}
	registered := blockcodecs.FindCodecByName(name)
	if registered == nil {
		return nil, fmt.Errorf("unsupported compression codec %q", name)
	}
	return registered, nil
}

func newPooledZSTDCodec(level int) blockcodecs.Codec {
	codec, err := blockzstd.NewPooledCodec(level)
	if err != nil {
		panic(err)
	}
	return codec
}
