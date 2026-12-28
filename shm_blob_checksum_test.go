package lazily

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
)

// The checksum of a descriptor is a u64 on the wire, and ShmBlobRef.Checksum
// holds its 64 bits in an int64. Half of all checksums have the top bit set.

// checksumFrame is a Delta that carries one descriptor with the checksum given
// as JSON text, as another binding writes it.
func checksumFrame(checksum string) string {
	return `{"Delta":{"base_epoch":8,"epoch":9,"ops":[{"SlotValue":{"node":7,"payload":` +
		`{"SharedBlob":{"offset":40,"len":17,"generation":2,"epoch":5,"checksum":` + checksum + `}}}}]}}`
}

// checksumFrameMsgpack is the same frame as MessagePack. It is packed from the
// JSON text, so it does not go through ShmBlobRef.
func checksumFrameMsgpack(t *testing.T, checksum string) []byte {
	t.Helper()
	tree, err := msgpackTreeFromJSON([]byte(checksumFrame(checksum)))
	if err != nil {
		t.Fatal(err)
	}
	packed, err := msgpackEncodeValue(tree)
	if err != nil {
		t.Fatal(err)
	}
	return packed
}

func checksumOfFrame(t *testing.T, m IpcMessage) ShmBlobRef {
	t.Helper()
	delta, ok := m.(IpcMessageDelta)
	if !ok {
		t.Fatalf("decoded %T, want a Delta", m)
	}
	return delta.Value.Ops[0].(DeltaOpSlotValue).Payload.(IpcValueSharedBlob).Blob
}

func TestShmBlobChecksumCoversTheU64Range(t *testing.T) {
	for _, checksum := range []uint64{
		0, 1, math.MaxInt64, 1 << 63, 13098019626228322701, math.MaxUint64,
	} {
		t.Run(fmt.Sprint(checksum), func(t *testing.T) {
			text := fmt.Sprint(checksum)
			message := IpcMessageDelta{Value: Delta{BaseEpoch: 8, Epoch: 9, Ops: []DeltaOp{
				DeltaOpSlotValue{Node: 7, Payload: IpcValueSharedBlob{Blob: ShmBlobRef{
					Offset: 40, Len: 17, Generation: 2, Epoch: 5, Checksum: int64(checksum),
				}}},
			}}}

			wire, err := message.EncodeJSON()
			if err != nil {
				t.Fatal(err)
			}
			if string(wire) != checksumFrame(text) {
				t.Errorf("wrote JSON\n%s\nwant\n%s", wire, checksumFrame(text))
			}
			packed, err := EncodeIpcMessageMsgpack(message)
			if err != nil {
				t.Fatal(err)
			}
			if want := checksumFrameMsgpack(t, text); !bytes.Equal(packed, want) {
				t.Errorf("wrote MessagePack\n%x\nwant\n%x", packed, want)
			}

			if m, err := IpcMessageFromWire([]byte(checksumFrame(text))); err != nil {
				t.Errorf("read JSON: %v", err)
			} else if got := checksumOfFrame(t, m).Checksum; uint64(got) != checksum {
				t.Errorf("read JSON checksum %d", uint64(got))
			}
			if m, err := DecodeIpcMessageMsgpack(checksumFrameMsgpack(t, text)); err != nil {
				t.Errorf("read MessagePack: %v", err)
			} else if got := checksumOfFrame(t, m).Checksum; uint64(got) != checksum {
				t.Errorf("read MessagePack checksum %d", uint64(got))
			}
		})
	}
}

func TestShmBlobChecksumOutsideU64IsRefused(t *testing.T) {
	for _, checksum := range []string{"-1", "-9223372036854775808", "18446744073709551616", "1.5"} {
		if _, err := IpcMessageFromWire([]byte(checksumFrame(checksum))); err == nil {
			t.Errorf("JSON checksum %s was accepted", checksum)
		}
	}
	for _, checksum := range []string{"-1", "-9223372036854775808"} {
		if _, err := DecodeIpcMessageMsgpack(checksumFrameMsgpack(t, checksum)); err == nil {
			t.Errorf("MessagePack checksum %s was accepted", checksum)
		}
	}
	// The other fields hold no more than 2^63 - 1, and refuse a larger value.
	for _, field := range []string{"offset", "len", "generation", "epoch"} {
		wire := strings.Replace(
			`{"offset":1,"len":1,"generation":1,"epoch":1,"checksum":1}`,
			`"`+field+`":1`, `"`+field+`":9223372036854775808`, 1)
		var ref ShmBlobRef
		if err := json.Unmarshal([]byte(wire), &ref); err == nil {
			t.Errorf("%s 2^63 was accepted as %v", field, ref)
		}
	}
}

// A blob of a real backend, sent through both codecs, still resolves. The
// payload is that of conformance/arena_blob.json, whose checksum is above 2^63.
func TestShmBlobWithHighChecksumResolvesAfterBothCodecs(t *testing.T) {
	payload := []byte("lazily shared-memory blob arena")
	backend := NewInProcessBackend()
	ref, err := backend.Write(payload)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(ref.Checksum) != 13098019626228322701 {
		t.Fatalf("checksum = %d", uint64(ref.Checksum))
	}
	message := IpcMessageDelta{Value: Delta{BaseEpoch: 8, Epoch: 9, Ops: []DeltaOp{
		DeltaOpSlotValue{Node: 7, Payload: IpcValueSharedBlob{Blob: ref}},
	}}}

	wire, err := message.EncodeJSON()
	if err != nil {
		t.Fatal(err)
	}
	fromJSON, err := IpcMessageFromWire(wire)
	if err != nil {
		t.Fatal(err)
	}
	packed, err := EncodeIpcMessageMsgpack(message)
	if err != nil {
		t.Fatal(err)
	}
	fromMsgpack, err := DecodeIpcMessageMsgpack(packed)
	if err != nil {
		t.Fatal(err)
	}
	for codec, m := range map[string]IpcMessage{"json": fromJSON, "msgpack": fromMsgpack} {
		if got, ok := backend.ReadView(checksumOfFrame(t, m)); !ok || !bytes.Equal(got, payload) {
			t.Errorf("%s: descriptor %v resolved to %v, %v", codec, checksumOfFrame(t, m), got, ok)
		}
	}
}

func TestShmBlobRefHelpersAcceptAHighChecksum(t *testing.T) {
	checksum := uint64(13098019626228322701)
	ref, err := NewShmBlobRef(0, 10, 1, 0, int64(checksum))
	if err != nil {
		t.Fatal(err)
	}
	if !ValidateBlobRef(ref, nil) {
		t.Error("ValidateBlobRef refused it")
	}
	if !strings.Contains(ref.String(), "checksum=13098019626228322701,") {
		t.Errorf("printed as %s", ref)
	}
}
